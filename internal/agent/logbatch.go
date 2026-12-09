package agent

import (
	"sync"
	"time"

	"google.golang.org/grpc"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// The agent ships log lines in batches on StreamLogBatches (#2328): a batch
// goes out when it holds logBatchLines lines or logBatchBytes bytes of text,
// or logBatchInterval after its first line, whichever comes first. The
// interval bounds how late a quiet task's line reaches a follower.
const (
	logBatchLines    = 100
	logBatchBytes    = 256 << 10
	logBatchInterval = 200 * time.Millisecond
)

// logBatchesHeaderKey is the response header with which the control plane
// confirms it serves StreamLogBatches; agentrpc mirrors it.
const logBatchesHeaderKey = "dexaflow-log-batches"

// batchStream is a StreamLogBatches stream behind the line by line logStream
// interface, so grpcLogSink keeps one code path for both RPCs. Send collects
// lines and sends them as one LogBatch per the limits above; a timer sends a
// partial batch after logBatchInterval. Its Send and Flush are serialized by
// mu, which is taken inside grpcLogSink.mu on the Send path, and never the
// other way round: a timer flush that fails tells the sink through onFail
// after releasing mu.
//
// Lines of a batch whose send failed are kept (takeUnsent), so the sink can
// put them on the re-opened stream as it does with a line whose own send
// failed.
type batchStream struct {
	grpc.BidiStreamingClient[agentv1.LogBatch, agentv1.LogAck]

	onFail func(*batchStream) // a timer flush failed; may be nil
	after  func(time.Duration, func()) *time.Timer

	mu     sync.Mutex
	buf    []*agentv1.LogLine
	bytes  int
	timer  *time.Timer
	gen    uint64             // counts the timers set, so a stale one does nothing
	err    error              // the send that failed; every later call returns it
	unsent []*agentv1.LogLine // the lines of that send, and those after it
}

func newBatchStream(s grpc.BidiStreamingClient[agentv1.LogBatch, agentv1.LogAck], onFail func(*batchStream)) *batchStream {
	return &batchStream{BidiStreamingClient: s, onFail: onFail, after: time.AfterFunc}
}

// Send adds line to the current batch, and sends the batch once it is full.
// After a failed send it keeps line with the unsent ones and returns the
// error of that send.
func (b *batchStream) Send(line *agentv1.LogLine) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.err != nil {
		b.unsent = append(b.unsent, line)
		return b.err
	}
	if len(b.buf) > 0 && b.bytes+len(line.Message) > logBatchBytes {
		if err := b.flushLocked(); err != nil {
			b.unsent = append(b.unsent, line)
			return err
		}
	}
	b.buf = append(b.buf, line)
	b.bytes += len(line.Message)
	if len(b.buf) >= logBatchLines || b.bytes >= logBatchBytes {
		return b.flushLocked()
	}
	if b.timer == nil {
		b.gen++
		gen := b.gen
		b.timer = b.after(logBatchInterval, func() { b.timedFlush(gen) })
	}
	return nil
}

// Flush sends the current batch, if any.
func (b *batchStream) Flush() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.err != nil {
		return b.err
	}
	return b.flushLocked()
}

// CloseSend sends the current batch, then half-closes the stream.
func (b *batchStream) CloseSend() error {
	if err := b.Flush(); err != nil {
		return err
	}
	return b.BidiStreamingClient.CloseSend()
}

// takeUnsent returns the lines a failed send left, oldest first, and forgets
// them.
func (b *batchStream) takeUnsent() []*agentv1.LogLine {
	b.mu.Lock()
	defer b.mu.Unlock()
	lines := b.unsent
	b.unsent = nil
	return lines
}

// failed reports the error of a failed send, nil while the stream works.
func (b *batchStream) failed() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.err
}

// flushLocked sends buf as one batch. Caller holds mu.
func (b *batchStream) flushLocked() error {
	if b.timer != nil {
		b.timer.Stop()
		b.timer = nil
	}
	if len(b.buf) == 0 {
		return nil
	}
	lines := b.buf
	b.buf, b.bytes = nil, 0
	if err := b.BidiStreamingClient.Send(&agentv1.LogBatch{Lines: lines}); err != nil {
		b.err = err
		b.unsent = append(lines, b.unsent...)
		return err
	}
	return nil
}

// timedFlush sends a partial batch logBatchInterval after its first line. A
// timer that fired while a full batch was being sent, and so belongs to a
// batch that is already gone, does nothing.
func (b *batchStream) timedFlush(gen uint64) {
	b.mu.Lock()
	if gen != b.gen || b.timer == nil || b.err != nil {
		b.mu.Unlock()
		return
	}
	err := b.flushLocked()
	b.mu.Unlock()
	if err != nil && b.onFail != nil {
		b.onFail(b)
	}
}
