// Command remote_waits measures what N waiting remote tasks cost the control
// plane when each one waits as ADR 0130 decides: parked in up_for_reschedule
// with no pod, then woken for one short poke that reads its handle from the
// task state store, writes it back and reschedules.
//
// It drives the real scheduler (Scheduler.Step on a 1 s tick), the real
// dispatcher (dispatch.Dispatcher behind the buffered pool, as the cluster
// profile wires it: 512 slots, 16 workers) and the real execution store the
// agent RPC handlers call, against a real Postgres. Only two things are fake:
// the executor, which hands each attempt to an in-process "pod" instead of
// creating one, and the pod itself, which makes the agent's calls of one poke
// (spec, running, heartbeat, state read, state write, reschedule) and sleeps
// for the time a poke takes. Kubernetes pod creation is not measured here;
// the pod create rate the run needs is reported next to the kube client's QPS.
//
// The tasks are seeded in steady state: every one already parked with its
// handle in the store and its next poke spread evenly over one wait, so the
// window measures the stationary poke rate N / wait, not a start up burst.
// --herd instead makes every task due at the same instant, as when a run
// submits all its remote tasks at once, and reports how long the first pokes
// take to drain and how the jitter spreads the second ones.
//
// Each poke reschedules with domain.RemoteSpec.NextPokeAt (ADR 0130 item 5:
// up to 20% shorter, moved down to a whole second) unless --jitter=false.
// --lean drops the poke's heartbeat and its handle write, which a poke that
// read an unchanged status does not need (item 7). --incremental reads
// active runs through the plan_changes feed (scheduler.incremental_tick,
// ADR 0115).
//
//	DATABASE_URL=... go run ./test/load/remote_waits --n 1000 --tasks-per-run 100 --wait 60s --window 90s
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/dexadata/dexaflow/internal/auth"
	"github.com/dexadata/dexaflow/internal/dispatch"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/execution"
	"github.com/dexadata/dexaflow/internal/observability"
	"github.com/dexadata/dexaflow/internal/planfeed"
	"github.com/dexadata/dexaflow/internal/scheduler"
	"github.com/dexadata/dexaflow/internal/storage"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "remote_waits: %v\n", err)
		os.Exit(1)
	}
}

type config struct {
	n           int
	tasksPerRun int
	wait        time.Duration
	window      time.Duration
	poke        time.Duration
	pods        int
	tick        time.Duration
	buffer      int
	workers     int
	parkedOnly  bool
	herd        bool
	jitter      bool
	bucket      bool
	lean        bool
	incremental bool
	label       string
}

func parseFlags() (config, string, error) {
	var c config
	dbURL := flag.String("db", os.Getenv("DATABASE_URL"), "Postgres URL of a migrated database of its own")
	flag.IntVar(&c.n, "n", 1000, "waiting remote tasks")
	flag.IntVar(&c.tasksPerRun, "tasks-per-run", 100, "remote tasks per DAG run (n / tasks-per-run runs)")
	flag.DurationVar(&c.wait, "wait", 60*time.Second, "wait between two pokes of one task (the poll interval, or the backoff cap once reached)")
	flag.DurationVar(&c.window, "window", 90*time.Second, "measurement window")
	flag.DurationVar(&c.poke, "poke", 2*time.Second, "time one poke pod stays running between its first and last call")
	flag.IntVar(&c.pods, "pods", 4096, "most pokes in flight at once (fake pods)")
	flag.DurationVar(&c.tick, "tick", time.Second, "scheduler tick")
	flag.IntVar(&c.buffer, "buffer", 512, "buffered dispatch slots (cluster profile: 512)")
	flag.IntVar(&c.workers, "workers", 16, "buffered dispatch workers (cluster profile: 16)")
	flag.BoolVar(&c.parkedOnly, "parked-only", false, "park every task far in the future: the cost of N waiting tasks with no poke at all (the poller's floor)")
	flag.BoolVar(&c.herd, "herd", false, "make every task due at once instead of spread over one wait")
	flag.BoolVar(&c.jitter, "jitter", true, "reschedule with NextPokeAt (20% jitter, whole second buckets); false waits exactly --wait")
	flag.BoolVar(&c.bucket, "bucket", true, "with --jitter, move each poke down to a RemotePokeBucket boundary; false keeps the jittered time as is")
	flag.BoolVar(&c.lean, "lean", false, "skip the poke's heartbeat and its handle write (an unchanged status)")
	flag.BoolVar(&c.incremental, "incremental", false, "read active runs through the plan_changes feed (scheduler.incremental_tick on)")
	flag.StringVar(&c.label, "label", "", "label printed in the result line")
	flag.Parse()
	if *dbURL == "" {
		return c, "", errors.New("pass --db or set DATABASE_URL")
	}
	if c.tasksPerRun <= 0 || c.n%c.tasksPerRun != 0 {
		return c, "", errors.New("--n must be a positive multiple of --tasks-per-run")
	}
	if c.herd && c.parkedOnly {
		return c, "", errors.New("--herd and --parked-only exclude each other")
	}
	if c.wait%time.Second != 0 {
		return c, "", errors.New("--wait must be whole seconds, as poll_interval_seconds is")
	}
	return c, *dbURL, nil
}

func run() error {
	c, dbURL, err := parseFlags()
	if err != nil {
		return err
	}
	ctx := context.Background()
	pg, err := storage.NewPostgres(ctx, storage.DatabaseOptions{URL: dbURL, MaxOpenConns: 48, MaxIdleConns: 48})
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer pg.Close()
	prefix := fmt.Sprintf("rw%d", time.Now().UnixNano())
	defer cleanup(ctx, pg, prefix)

	sz, err := prepare(ctx, pg, prefix, c)
	if err != nil {
		return err
	}
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	sched, h, closeDispatch, err := wire(ctx, pg, c, logger)
	if err != nil {
		return err
	}
	defer closeDispatch()
	w, err := measure(ctx, pg, sched, h, c)
	if err != nil {
		return err
	}
	// Let the pokes in flight end before the deferred cleanup deletes
	// their runs under them.
	closeDispatch()
	h.drain(c.poke + 30*time.Second)
	out, err := json.Marshal(w.result(c, h, sz))
	if err != nil {
		return err
	}
	fmt.Println(string(out))
	return nil
}

// prepare seeds the tasks, vacuums the tables they live in and returns
// their sizes.
func prepare(ctx context.Context, pg *storage.Postgres, prefix string, c config) (sizes, error) {
	t0 := time.Now()
	if err := seed(ctx, pg, prefix, c); err != nil {
		return sizes{}, err
	}
	fmt.Fprintf(os.Stderr, "seeded %d tasks in %d runs in %s\n", c.n, c.n/c.tasksPerRun, time.Since(t0).Round(time.Millisecond))
	for _, table := range []string{"task_instances", "task_state_store"} {
		if _, err := pg.Pool.Exec(ctx, "VACUUM ANALYZE "+table); err != nil {
			return sizes{}, fmt.Errorf("vacuum %s: %w", table, err)
		}
	}
	return tableSizes(ctx, pg)
}

// wire builds the scheduler and the dispatcher the way the cluster profile
// does, with the harness as the executor.
func wire(ctx context.Context, pg *storage.Postgres, c config, logger *slog.Logger) (*scheduler.Scheduler, *harness, func(), error) {
	schedStore := storage.NewSchedulerStore(pg)
	execStore := storage.NewExecutionStore(pg)
	sched := scheduler.NewScheduler(schedStore, logger, c.tick)
	sched.SetLeading(true)
	metrics := observability.NewMetrics(prometheus.NewRegistry())
	sched.SetRecorder(metrics)
	if c.incremental {
		feed := planfeed.New(storage.NewPlanFeedStore(pg), metrics)
		feed.SetLogger(logger)
		feed.OnFailover(sched.DatabaseFailover)
		sched.SetIncrementalTick(scheduler.IncrementalOn, planfeed.NewSource(feed, schedStore))
	}

	secs := int(c.wait / time.Second)
	h := &harness{exec: execStore, c: c, due: map[string]time.Time{}, sem: make(chan struct{}, c.pods),
		spec: domain.RemoteSpec{PollIntervalSeconds: &secs, MaxPollIntervalSeconds: &secs}, first: map[string]bool{}}
	if err := h.loadDue(ctx, pg); err != nil {
		return nil, nil, nil, err
	}
	issuer := auth.NewJWTAuthenticator(nil, strings.Repeat("k", 48), time.Hour)
	inner := dispatch.NewDispatcher(h, execStore, issuer, "localhost:9090", time.Hour)
	failures := scheduler.NewAsyncDispatchFailures(schedStore, logger)
	failures.SetBackpressureSignal(sched.Backpressure())
	bd := dispatch.NewBuffered(inner, failures, logger, metrics, dispatch.BufferConfig{BufferSize: c.buffer, Workers: c.workers}) //nolint:contextcheck // the buffered workers detach from the caller's context, as the server wires them
	sched.SetDispatcher(bd)
	var once sync.Once
	closeDispatch := func() {
		once.Do(func() {
			if err := bd.Close(); err != nil {
				fmt.Fprintf(os.Stderr, "closing the dispatcher: %v\n", err)
			}
		})
	}
	return sched, h, closeDispatch, nil
}

// window is what one measurement window saw.
type window struct {
	start          time.Time
	elapsed        time.Duration
	steps          []time.Duration
	db             counters
	selfCPU, pgCPU float64
}

// measure warms the scheduler up, then ticks it for the window and takes
// the counters around it.
func measure(ctx context.Context, pg *storage.Postgres, sched *scheduler.Scheduler, h *harness, c config) (window, error) {
	for i := 0; i < 3; i++ {
		if err := sched.Step(ctx); err != nil {
			return window{}, fmt.Errorf("warm-up step: %w", err)
		}
	}
	h.reset()
	before, err := pgCounters(ctx, pg)
	if err != nil {
		return window{}, err
	}
	pgBefore, selfBefore := postgresCPU(), selfCPU()
	start := time.Now()
	w := window{start: start}
	ticker := time.NewTicker(c.tick)
	defer ticker.Stop()
	deadline := start.Add(c.window)
	for now := range ticker.C {
		if now.After(deadline) {
			break
		}
		s := time.Now()
		if serr := sched.Step(ctx); serr != nil {
			return window{}, fmt.Errorf("step: %w", serr)
		}
		w.steps = append(w.steps, time.Since(s))
	}
	w.elapsed = time.Since(start)
	w.selfCPU, w.pgCPU = selfCPU()-selfBefore, postgresCPU()-pgBefore
	after, err := pgCounters(ctx, pg)
	if err != nil {
		return window{}, err
	}
	w.db = after.sub(before)
	sort.Slice(w.steps, func(i, j int) bool { return w.steps[i] < w.steps[j] })
	return w, nil
}

func (w window) result(c config, h *harness, sz sizes) result {
	pokes := h.pokes.Load()
	lags := h.lagSnapshot()
	secs := w.elapsed.Seconds()
	d := w.db
	res := result{
		Label:           c.label,
		N:               c.n,
		TasksPerRun:     c.tasksPerRun,
		Runs:            c.n / c.tasksPerRun,
		WaitSeconds:     c.wait.Seconds(),
		ParkedOnly:      c.parkedOnly,
		Herd:            c.herd,
		Jitter:          c.jitter,
		Bucket:          c.jitter && c.bucket,
		Lean:            c.lean,
		Incremental:     c.incremental,
		HerdDrainS:      h.drainedAt(),
		PeakPokesPer5s:  h.peakBucket(),
		WindowSeconds:   secs,
		ExpectedPokesS:  expectedRate(c),
		PokesS:          float64(pokes) / secs,
		PokeErrors:      h.errors.Load(),
		StepP50ms:       ms(pct(w.steps, 0.5)),
		StepP95ms:       ms(pct(w.steps, 0.95)),
		StepMaxms:       ms(pct(w.steps, 1)),
		Ticks:           len(w.steps),
		LagP50s:         pct(lags, 0.5).Seconds(),
		LagP95s:         pct(lags, 0.95).Seconds(),
		LagP99s:         pct(lags, 0.99).Seconds(),
		LagMaxs:         pct(lags, 1).Seconds(),
		ControlPlaneCPU: w.selfCPU / secs,
		PostgresCPU:     w.pgCPU / secs,
		TxS:             float64(d.xact) / secs,
		RowsWrittenS:    float64(d.ins+d.upd+d.del) / secs,
		RowsReadS:       float64(d.fetched+d.returned) / secs,
		WALBytesS:       float64(d.wal) / secs,
		TIBytes:         sz.ti,
		StateBytes:      sz.state,
		RunBytes:        sz.runs,
	}
	if pokes > 0 {
		res.TxPerPoke = float64(d.xact) / float64(pokes)
		res.WALPerPoke = float64(d.wal) / float64(pokes)
		res.CPMsPerPoke = res.ControlPlaneCPU * 1000 / res.PokesS
		res.PGMsPerPoke = res.PostgresCPU * 1000 / res.PokesS
	}
	return res
}

type result struct {
	Label           string  `json:"label"`
	N               int     `json:"n"`
	TasksPerRun     int     `json:"tasks_per_run"`
	Runs            int     `json:"runs"`
	WaitSeconds     float64 `json:"wait_s"`
	ParkedOnly      bool    `json:"parked_only"`
	Herd            bool    `json:"herd"`
	Jitter          bool    `json:"jitter"`
	Bucket          bool    `json:"bucket"`
	Lean            bool    `json:"lean"`
	Incremental     bool    `json:"incremental"`
	HerdDrainS      float64 `json:"herd_first_pokes_done_s"`
	PeakPokesPer5s  int     `json:"peak_pokes_due_per_5s"`
	WindowSeconds   float64 `json:"window_s"`
	ExpectedPokesS  float64 `json:"expected_pokes_per_s"`
	PokesS          float64 `json:"pokes_per_s"`
	PokeErrors      int64   `json:"poke_errors"`
	Ticks           int     `json:"ticks"`
	StepP50ms       float64 `json:"step_p50_ms"`
	StepP95ms       float64 `json:"step_p95_ms"`
	StepMaxms       float64 `json:"step_max_ms"`
	LagP50s         float64 `json:"lag_p50_s"`
	LagP95s         float64 `json:"lag_p95_s"`
	LagP99s         float64 `json:"lag_p99_s"`
	LagMaxs         float64 `json:"lag_max_s"`
	ControlPlaneCPU float64 `json:"control_plane_cores"`
	PostgresCPU     float64 `json:"postgres_cores"`
	CPMsPerPoke     float64 `json:"control_plane_cpu_ms_per_poke"`
	PGMsPerPoke     float64 `json:"postgres_cpu_ms_per_poke"`
	TxS             float64 `json:"db_tx_per_s"`
	TxPerPoke       float64 `json:"db_tx_per_poke"`
	RowsWrittenS    float64 `json:"db_rows_written_per_s"`
	RowsReadS       float64 `json:"db_rows_read_per_s"`
	WALBytesS       float64 `json:"wal_bytes_per_s"`
	WALPerPoke      float64 `json:"wal_bytes_per_poke"`
	TIBytes         int64   `json:"task_instances_bytes"`
	StateBytes      int64   `json:"task_state_store_bytes"`
	RunBytes        int64   `json:"dag_runs_bytes"`
}

// expectedRate is N / wait, the rate the scheduler is asked for. The rate a
// run reaches is N / (wait + poke delay + poke time), a little lower.
func expectedRate(c config) float64 {
	if c.parkedOnly {
		return 0
	}
	wait := c.wait.Seconds()
	if c.jitter {
		// The mean of NextPokeAt's wait: 10% shorter, less half a bucket.
		wait *= 1 - domain.RemotePokeJitter/2
		if c.bucket {
			wait -= domain.RemotePokeBucket.Seconds() / 2
		}
	}
	return float64(c.n) / wait
}

// harness is the fake executor and the fake pods.
type harness struct {
	exec   *storage.ExecutionStore
	c      config
	sem    chan struct{}
	pokes  atomic.Int64
	errors atomic.Int64

	spec domain.RemoteSpec // a fixed wait of --wait, for NextPokeAt

	mu       sync.Mutex
	due      map[string]time.Time // task instance id -> when its poke was due
	lags     []time.Duration
	first    map[string]bool // task instances whose first poke in the window ended
	drained  time.Time       // when the last of them ended
	earliest time.Time       // the earliest seeded due time
	buckets  map[int64]int   // rescheduled pokes per 5 s bucket of their due time
}

// drainedAt is how long after the earliest seeded due time every task had
// made one poke (the herd's drain time), 0 when some never did.
func (h *harness) drainedAt() float64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.first) < h.c.n || h.drained.IsZero() {
		return 0
	}
	return h.drained.Sub(h.earliest).Seconds()
}

// peakBucket is the most pokes the window's reschedules made due in one
// 5 s bucket: the herd's second wave.
func (h *harness) peakBucket() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	peak := 0
	for _, n := range h.buckets {
		peak = max(peak, n)
	}
	return peak
}

// Execute takes the place of the pod executor: the attempt starts at once in
// a goroutine, which is where a pod would be created. The lag is measured
// here, from the time the poke was due to the time its pod would be created.
func (h *harness) Execute(ctx context.Context, req execution.Request) (execution.Disposition, error) {
	now := time.Now()
	h.mu.Lock()
	if at, ok := h.due[req.TaskInstanceID]; ok {
		h.lags = append(h.lags, now.Sub(at))
	}
	h.mu.Unlock()
	h.sem <- struct{}{}
	// The pod outlives the dispatch call, so it keeps the values of ctx
	// but not its cancellation.
	go h.poke(context.WithoutCancel(ctx), req)
	return execution.Dispatched, nil
}

// poke makes the calls one remote poke makes through the agent: the spec,
// running, one heartbeat, the handle read, the handle write and the
// reschedule. Logs are not sent.
func (h *harness) poke(ctx context.Context, req execution.Request) {
	defer func() { <-h.sem }()
	id := auth.AgentIdentity{
		TaskInstanceID: req.TaskInstanceID, TenantID: req.TenantID, DagID: req.DagID,
		RunID: req.RunID, TaskID: req.TaskID, TryNumber: req.TryNumber,
		AttemptEpoch: req.AttemptEpoch, HasAttemptEpoch: true,
	}
	if err := h.pokeCalls(ctx, id); err != nil {
		if h.errors.Add(1) <= 5 {
			fmt.Fprintf(os.Stderr, "poke %s: %v\n", req.TaskID, err)
		}
		return
	}
	h.pokes.Add(1)
}

func (h *harness) pokeCalls(ctx context.Context, id auth.AgentIdentity) error {
	if _, err := h.exec.TaskSpec(ctx, id); err != nil {
		return fmt.Errorf("spec: %w", err)
	}
	if err := h.exec.ReportState(ctx, id, domain.TaskStateRunning, 0, ""); err != nil {
		return fmt.Errorf("running: %w", err)
	}
	if !h.c.lean {
		if err := h.exec.RecordHeartbeat(ctx, id); err != nil {
			return fmt.Errorf("heartbeat: %w", err)
		}
	}
	raw, found, err := h.exec.GetTaskState(ctx, id, handleKey)
	if err != nil {
		return fmt.Errorf("state read: %w", err)
	}
	if !found {
		return errors.New("state read: no handle")
	}
	var hdl map[string]any
	if derr := json.Unmarshal(raw, &hdl); derr != nil {
		return fmt.Errorf("decoding the handle: %w", derr)
	}
	polls, ok := hdl["polls"].(float64)
	if !ok {
		return errors.New("the handle has no poll count")
	}
	hdl["polls"] = polls + 1
	hdl["last_status"] = "RUNNING"
	time.Sleep(h.c.poke)
	if !h.c.lean {
		val, err := json.Marshal(hdl)
		if err != nil {
			return fmt.Errorf("encoding the handle: %w", err)
		}
		if werr := h.exec.SetTaskState(ctx, id, handleKey, val, nil); werr != nil {
			return fmt.Errorf("state write: %w", werr)
		}
	}
	now := time.Now()
	next := h.nextPoke(now)
	h.mu.Lock()
	h.due[id.TaskInstanceID] = next
	if !h.first[id.TaskInstanceID] {
		h.first[id.TaskInstanceID] = true
		h.drained = now
	}
	h.buckets[next.Truncate(5*time.Second).Unix()]++
	h.mu.Unlock()
	if rerr := h.exec.Reschedule(ctx, id, next); rerr != nil {
		return fmt.Errorf("reschedule: %w", rerr)
	}
	return nil
}

// nextPoke is when the poke after one ending at now falls due: NextPokeAt
// with --jitter, the jittered time unrounded with --bucket=false, or
// exactly --wait later.
func (h *harness) nextPoke(now time.Time) time.Time {
	switch {
	case h.c.jitter && h.c.bucket:
		return h.spec.NextPokeAt(now, 0, rand.Float64()) //nolint:gosec // jitter, not a secret
	case h.c.jitter:
		return now.Add(time.Duration(float64(h.c.wait) * (1 - domain.RemotePokeJitter*rand.Float64()))) //nolint:gosec // jitter, not a secret
	default:
		return now.Add(h.c.wait)
	}
}

// handleKey is the state store key of a remote task's handle (ADR 0130
// item 2).
const handleKey = "dexaflow.remote"

func (h *harness) loadDue(ctx context.Context, pg *storage.Postgres) error {
	rows, err := pg.Pool.Query(ctx, `SELECT id::text, reschedule_at FROM task_instances WHERE state = 'up_for_reschedule'`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var at time.Time
		if err := rows.Scan(&id, &at); err != nil {
			return err
		}
		h.due[id] = at
		if h.earliest.IsZero() || at.Before(h.earliest) {
			h.earliest = at
		}
	}
	return rows.Err()
}

// drain waits, at most for timeout, until no poke is in flight.
func (h *harness) drain(timeout time.Duration) {
	deadline := time.After(timeout)
	for i := 0; i < cap(h.sem); i++ {
		select {
		case h.sem <- struct{}{}:
		case <-deadline:
			return
		}
	}
}

func (h *harness) reset() {
	h.mu.Lock()
	h.lags = nil
	h.first = map[string]bool{}
	h.drained = time.Time{}
	h.buckets = map[int64]int{}
	h.mu.Unlock()
	h.pokes.Store(0)
	h.errors.Store(0)
}

func (h *harness) lagSnapshot() []time.Duration {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := append([]time.Duration(nil), h.lags...)
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// seed registers one DAG of tasksPerRun reschedule mode tasks, starts n /
// tasksPerRun runs of it, and parks every task in up_for_reschedule on try 1
// with a handle in the task state store, its next poke spread evenly over one
// wait (or a day ahead with --parked-only).
func seed(ctx context.Context, pg *storage.Postgres, prefix string, c config) error {
	repo := storage.NewRepository(pg)
	store := storage.NewSchedulerStore(pg)
	tasks := make([]domain.TaskSpec, c.tasksPerRun)
	for i := range tasks {
		tasks[i] = domain.TaskSpec{TaskID: fmt.Sprintf("remote_%04d", i), Type: domain.TaskTypePython}
	}
	dagID := prefix + "_remote"
	spec := domain.DAGSpec{SchemaVersion: "1.0", DagID: dagID, DagVersion: "v1", Image: "img:v1", MaxActiveRuns: 1_000_000, Tasks: tasks}
	hash, err := spec.CanonicalHash()
	if err != nil {
		return err
	}
	if _, rerr := repo.RegisterDagVersion(ctx, "default", spec, hash); rerr != nil {
		return fmt.Errorf("register: %w", rerr)
	}
	runs := c.n / c.tasksPerRun
	base := time.Now().UTC().Add(-time.Duration(runs) * time.Minute)
	for r := 0; r < runs; r++ {
		if _, cerr := repo.CreateDagRun(ctx, "default", dagID, domain.DagRun{
			RunID: fmt.Sprintf("r%05d", r), State: domain.DagRunStateRunning, RunType: "manual", LogicalDate: base.Add(time.Duration(r) * time.Minute),
		}); cerr != nil {
			return fmt.Errorf("run %d: %w", r, cerr)
		}
	}
	active, err := store.ActiveRuns(ctx)
	if err != nil {
		return err
	}
	for _, r := range active {
		if r.DagID != dagID {
			continue
		}
		if err := store.MaterializeTasks(ctx, r.RunID, tasks); err != nil {
			return fmt.Errorf("materialize: %w", err)
		}
	}
	spread := c.wait.Seconds()
	offset := 0.0
	switch {
	case c.parkedOnly:
		offset = 86400
	case c.herd:
		// Every task due at one instant, after the vacuum and the warm-up.
		spread, offset = 0, 20
	}
	// Steady state: the task instance looks as it does after its first poke,
	// with the pod fields a real attempt fills, and its handle stored.
	if _, err := pg.Pool.Exec(ctx, `
		WITH ti AS (
			SELECT ti.id, row_number() OVER (ORDER BY ti.id) AS k, count(*) OVER () AS total
			FROM task_instances ti JOIN dag_runs r ON r.id = ti.dag_run_id JOIN dags d ON d.id = r.dag_id
			WHERE d.dag_id = $1)
		UPDATE task_instances t SET state = 'up_for_reschedule', try_number = 1, attempt_epoch = 1,
			reschedule_at = now() + make_interval(secs => $3 + $2 * ti.k / ti.total),
			first_reschedule_at = now() - interval '10 minutes', started_at = now() - interval '10 minutes',
			queued_at = now() - interval '10 minutes', scheduled_at = now() - interval '10 minutes',
			pod_name = 'df-' || substr(md5(t.id::text), 1, 20), node_name = 'gke-pool-a-' || substr(md5(t.id::text), 1, 8),
			hostname = 'df-' || substr(md5(t.id::text), 1, 20), log_url = 'https://dexaflow.example/logs/' || t.id::text,
			last_heartbeat_at = now() - interval '9 minutes'
		FROM ti WHERE t.id = ti.id`, dagID, spread, offset); err != nil {
		return fmt.Errorf("parking: %w", err)
	}
	if _, err := pg.Pool.Exec(ctx, `
		INSERT INTO task_state_store (tenant_id, task_instance_id, key, value)
		SELECT t.tenant_id, t.id, $2, jsonb_build_object(
			'phase', 'running', 'token', md5(t.id::text) || md5(t.task_id), 'job_id', 'job_' || md5(t.id::text || 'job'),
			'try_number', 1, 'submitted_at', to_char(now() - interval '10 minutes', 'YYYY-MM-DD"T"HH24:MI:SS"Z"'),
			'polls', 3, 'last_status', 'RUNNING')
		FROM task_instances t JOIN dag_runs r ON r.id = t.dag_run_id JOIN dags d ON d.id = r.dag_id
		WHERE d.dag_id = $1`, dagID, handleKey); err != nil {
		return fmt.Errorf("handles: %w", err)
	}
	return nil
}

type sizes struct{ ti, state, runs int64 }

func tableSizes(ctx context.Context, pg *storage.Postgres) (sizes, error) {
	var s sizes
	err := pg.Pool.QueryRow(ctx, `SELECT pg_total_relation_size('task_instances'), pg_total_relation_size('task_state_store'), pg_total_relation_size('dag_runs')`).Scan(&s.ti, &s.state, &s.runs)
	return s, err
}

type counters struct{ xact, ins, upd, del, fetched, returned, wal int64 }

func (a counters) sub(b counters) counters {
	return counters{a.xact - b.xact, a.ins - b.ins, a.upd - b.upd, a.del - b.del, a.fetched - b.fetched, a.returned - b.returned, a.wal - b.wal}
}

func pgCounters(ctx context.Context, pg *storage.Postgres) (counters, error) {
	var c counters
	err := pg.Pool.QueryRow(ctx, `
		SELECT xact_commit + xact_rollback, tup_inserted, tup_updated, tup_deleted, tup_fetched, tup_returned,
		       pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')::bigint
		FROM pg_stat_database WHERE datname = current_database()`).Scan(&c.xact, &c.ins, &c.upd, &c.del, &c.fetched, &c.returned, &c.wal)
	return c, err
}

// selfCPU is this process's user + system CPU in seconds: the scheduler, the
// dispatcher, the execution store calls the agent RPCs make, and the fake
// pods' few lines of glue.
func selfCPU() float64 {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0
	}
	return tv(ru.Utime) + tv(ru.Stime)
}

func tv(t syscall.Timeval) float64 { return float64(t.Sec) + float64(t.Usec)/1e6 }

// postgresCPU sums user + system CPU of every live postgres process, in
// seconds (clock ticks of 100 Hz).
func postgresCPU() float64 {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return 0
	}
	var total float64
	for _, e := range entries {
		if _, err := strconv.Atoi(e.Name()); err != nil {
			continue
		}
		b, err := os.ReadFile("/proc/" + e.Name() + "/stat")
		if err != nil {
			continue
		}
		s := string(b)
		lp, rp := strings.IndexByte(s, '('), strings.LastIndexByte(s, ')')
		if lp < 0 || rp < lp || !strings.HasPrefix(s[lp+1:rp], "postgres") {
			continue
		}
		f := strings.Fields(s[rp+2:])
		if len(f) < 13 {
			continue
		}
		ut, uerr := strconv.ParseFloat(f[11], 64)
		st, serr := strconv.ParseFloat(f[12], 64)
		if uerr != nil || serr != nil {
			continue
		}
		total += (ut + st) / 100
	}
	return total
}

func cleanup(ctx context.Context, pg *storage.Postgres, prefix string) {
	like := prefix + "%"
	for _, q := range []string{
		`DELETE FROM dag_runs WHERE dag_id IN (SELECT id FROM dags WHERE dag_id LIKE $1)`,
		`DELETE FROM dags WHERE dag_id LIKE $1`,
	} {
		if _, err := pg.Pool.Exec(ctx, q, like); err != nil {
			fmt.Fprintf(os.Stderr, "cleanup: %v\n", err)
		}
	}
}

func pct(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	i := int(p*float64(len(sorted)-1) + 0.5)
	return sorted[i]
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
