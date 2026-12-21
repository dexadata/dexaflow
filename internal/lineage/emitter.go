package lineage

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/dexadata/dexaflow/internal/config"
	"github.com/dexadata/dexaflow/internal/domain"
	"github.com/dexadata/dexaflow/internal/scheduler"
)

// QueueSize bounds the events waiting to be sent. A catalog that is down or
// slow fills it, and further events are dropped and counted, so emission
// never holds the scheduler nor grows without bound.
const QueueSize = 4096

// Results counted by the emitter's observer.
const (
	ResultSent    = "sent"
	ResultFailed  = "failed"
	ResultDropped = "dropped"
)

// Emitter queues RunEvents and POSTs them, one at a time, to the configured
// OpenLineage endpoint. It implements scheduler.LineageEmitter.
type Emitter struct {
	b       builder
	url     string
	apiKey  string
	client  *http.Client
	queue   chan RunEvent
	observe func(result string)
	logger  *slog.Logger
	// datasets, when set, gives a successful task's event its datasets.
	datasets DatasetSource
}

var _ scheduler.LineageEmitter = (*Emitter)(nil)

// New returns an emitter for cfg, which must be enabled and valid. version
// is the server's, carried in each event's processing engine facet; observe,
// when not nil, is called once per event with its result.
func New(cfg config.LineageSection, version string, observe func(result string), logger *slog.Logger) *Emitter {
	if logger == nil {
		logger = slog.Default()
	}
	return &Emitter{
		b:       builder{namespace: cfg.Namespace, version: version},
		url:     cfg.URL,
		apiKey:  cfg.APIKey,
		client:  &http.Client{Timeout: cfg.Timeout},
		queue:   make(chan RunEvent, QueueSize),
		observe: observe,
		logger:  logger,
	}
}

// SetDatasets makes the emitter add to each successful task's event the
// datasets src returns. Call it before Run.
func (e *Emitter) SetDatasets(src DatasetSource) { e.datasets = src }

// RunStarted queues the START of a DAG run.
func (e *Emitter) RunStarted(run scheduler.RunState, at time.Time) {
	e.enqueue(e.b.runStarted(run, at))
}

// RunEnded queues the end of a DAG run and of each task instance that ran.
func (e *Emitter) RunEnded(run scheduler.RunState, state domain.DagRunState, at time.Time) {
	for _, ev := range e.b.runEnded(run, state, at) {
		e.enqueue(ev)
	}
}

func (e *Emitter) enqueue(ev RunEvent) {
	select {
	case e.queue <- ev:
	default:
		e.count(ResultDropped)
	}
}

// Run sends queued events until ctx ends, then sends what is still queued
// for at most the configured timeout, and returns.
func (e *Emitter) Run(ctx context.Context) {
	for {
		select {
		case ev := <-e.queue:
			e.send(ctx, ev)
		case <-ctx.Done():
			e.drain(ctx)
			return
		}
	}
}

// drain sends the events queued when the server stops, within one timeout
// that outlives the stopped parent.
func (e *Emitter) drain(parent context.Context) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), e.client.Timeout)
	defer cancel()
	for {
		select {
		case ev := <-e.queue:
			if ctx.Err() != nil {
				e.count(ResultDropped)
				continue
			}
			e.send(ctx, ev)
		default:
			return
		}
	}
}

func (e *Emitter) send(ctx context.Context, ev RunEvent) {
	e.addDatasets(ctx, &ev)
	if err := e.post(ctx, ev); err != nil {
		e.count(ResultFailed)
		e.logger.Warn("sending an OpenLineage event", "job", ev.Job.Name, "event", ev.EventType, "error", err)
		return
	}
	e.count(ResultSent)
}

// addDatasets reads the datasets of a successful task's event, on the
// sender goroutine, so the read never holds the scheduler. An event whose
// datasets cannot be read is still sent, without them.
func (e *Emitter) addDatasets(ctx context.Context, ev *RunEvent) {
	if e.datasets == nil || ev.task == nil {
		return
	}
	inputs, outputs, err := e.datasets.TaskDatasets(ctx, *ev.task)
	if err != nil {
		e.logger.Warn("reading a task's datasets for OpenLineage", "job", ev.Job.Name, "error", err)
		return
	}
	if inputs != nil {
		ev.Inputs = inputs
	}
	if outputs != nil {
		ev.Outputs = outputs
	}
}

func (e *Emitter) post(ctx context.Context, ev RunEvent) error {
	body, err := json.Marshal(ev)
	if err != nil {
		return fmt.Errorf("encoding: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.url, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if e.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+e.apiKey)
	}
	resp, err := e.client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }() //nolint:errcheck // the answer was read; a close error changes nothing
	if _, err := io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10)); err != nil {
		return fmt.Errorf("reading the answer: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return fmt.Errorf("endpoint answered %s", resp.Status)
	}
	return nil
}

func (e *Emitter) count(result string) {
	if e.observe != nil {
		e.observe(result)
	}
}
