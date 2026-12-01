package agent

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// batchServer serves StreamLogBatches. Its first stream ends after
// endFirstAfter batches, the way a control plane shutting down does; a
// resumed batch stream is answered Unimplemented when oldOnResume is set, as
// an older replica would during a rolling upgrade, and StreamLogs then takes
// the resume. old refuses every batch stream as unknown, as a control plane
// older than the batches does, and slowHeader holds the first stream's header
// back.
type batchServer struct {
	agentv1.UnimplementedAgentServiceServer
	endFirstAfter int
	oldOnResume   bool
	old           bool
	slowHeader    time.Duration

	mu          sync.Mutex
	streams     int
	batches     int
	lines       []string
	lineStreams int
}

func (s *batchServer) StreamLogBatches(stream grpc.BidiStreamingServer[agentv1.LogBatch, agentv1.LogAck]) error {
	md, _ := metadata.FromIncomingContext(stream.Context())
	resumed := len(md.Get(LogResumeMetadataKey)) > 0
	s.mu.Lock()
	first := s.streams == 0
	s.streams++
	s.mu.Unlock()
	if s.old || (resumed && s.oldOnResume) {
		return status.Error(codes.Unimplemented, "unknown method StreamLogBatches for service dexaflow.agent.v1.AgentService")
	}
	if first && s.slowHeader > 0 {
		time.Sleep(s.slowHeader)
	}
	header := metadata.Pairs(logBatchesHeaderKey, "1")
	if resumed {
		header.Set(LogResumedHeaderKey, "1")
	}
	if err := stream.SendHeader(header); err != nil {
		return err
	}
	for n := 1; ; n++ {
		batch, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		s.mu.Lock()
		s.batches++
		for _, l := range batch.GetLines() {
			s.lines = append(s.lines, l.GetMessage())
		}
		s.mu.Unlock()
		if first && n == s.endFirstAfter {
			return status.Error(codes.Unavailable, "control plane shutting down; log stream closed")
		}
	}
}

func (s *batchServer) StreamLogs(stream grpc.BidiStreamingServer[agentv1.LogLine, agentv1.LogAck]) error {
	md, _ := metadata.FromIncomingContext(stream.Context())
	if len(md.Get(LogResumeMetadataKey)) > 0 {
		if err := stream.SendHeader(metadata.Pairs(LogResumedHeaderKey, "1")); err != nil {
			return err
		}
	}
	s.mu.Lock()
	s.lineStreams++
	s.mu.Unlock()
	for {
		line, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		s.mu.Lock()
		s.lines = append(s.lines, line.GetMessage())
		s.mu.Unlock()
	}
}

func (s *batchServer) received() (lines []string, batches, lineStreams int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.lines...), s.batches, s.lineStreams
}

func openBatchSink(t *testing.T, srv *batchServer) *grpcLogSink {
	t.Helper()
	s := openSinkOn(t, srv, logBatchesHeaderWait)
	if !s.batches {
		t.Fatal("the sink did not take the batch stream the server offers")
	}
	return s
}

func openSinkOn(t *testing.T, srv *batchServer, batchWait time.Duration) *grpcLogSink {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	g := grpc.NewServer()
	agentv1.RegisterAgentServiceServer(g, srv)
	go func() { _ = g.Serve(lis) }()
	t.Cleanup(g.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	s, err := openLogSink(ctx, agentv1.NewAgentServiceClient(conn), batchWait)
	if err != nil {
		t.Fatal(err)
	}
	s.after = func(time.Duration) <-chan time.Time {
		ch := make(chan time.Time, 1)
		ch <- time.Time{}
		return ch
	}
	return s
}

// A control plane older than the batches refuses the RPC as unknown, and the
// sink ships the task's lines on StreamLogs.
func TestLogBatchFirstOpenFallsBackToStreamLogs(t *testing.T) {
	srv := &batchServer{old: true}
	s := openSinkOn(t, srv, logBatchesHeaderWait)
	if s.batches {
		t.Fatal("the sink took batches from a control plane that refused them")
	}
	sendLines(t, s, "a", 3)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if lines, batches, lineStreams := srv.received(); len(lines) != 3 || batches != 0 || lineStreams != 1 {
		t.Errorf("got %d lines, %d batches on %d line streams; want 3 lines on one StreamLogs", len(lines), batches, lineStreams)
	}
}

// A confirmation slower than the wait keeps the batch stream: only a control
// plane that serves it answers slowly, and dropping it for StreamLogs would
// leave a second writer open for the attempt.
func TestLogBatchSlowConfirmationKeepsTheBatchStream(t *testing.T) {
	srv := &batchServer{slowHeader: 300 * time.Millisecond}
	start := time.Now()
	s := openSinkOn(t, srv, 50*time.Millisecond)
	if waited := time.Since(start); waited > 250*time.Millisecond {
		t.Errorf("the sink waited %s for the confirmation, want about the 50ms bound", waited)
	}
	if !s.batches {
		t.Fatal("the sink left the batch stream on a slow confirmation")
	}
	sendLines(t, s, "a", 3)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if lines, _, lineStreams := srv.received(); len(lines) != 3 || lineStreams != 0 {
		t.Errorf("got %d lines with %d line streams; want 3 on the batch stream", len(lines), lineStreams)
	}
}

// A quiet line whose batch the timer sends on a stream that already ended is
// kept, and reaches the control plane on the re-opened stream without another
// line from the task to trigger it.
func TestLogBatchTimerFlushOnAnEndedStreamIsResent(t *testing.T) {
	srv := &batchServer{endFirstAfter: 1}
	s := openBatchSink(t, srv)
	sendLines(t, s, "a", logBatchLines) // one full batch; the server then ends the stream
	waitStreams(t, srv, 1)
	time.Sleep(50 * time.Millisecond) // let the end reach the client
	sendLines(t, s, "quiet", 1)
	deadline := time.Now().Add(10 * time.Second)
	for {
		lines, _, _ := srv.received()
		if lines[len(lines)-1] == "quiet" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the quiet line never reached the control plane")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

// A quiet task's line reaches the control plane within the batch interval,
// without waiting for the batch to fill or the task to end.
func TestLogBatchOfAQuietTaskGoesOutOnTheInterval(t *testing.T) {
	srv := &batchServer{}
	s := openBatchSink(t, srv)
	if err := s.Send(&agentv1.LogLine{Message: "alone"}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * logBatchInterval)
	for {
		if lines, _, _ := srv.received(); len(lines) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the lone line was not sent within the batch interval")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

// A batch never grows past logBatchBytes of text: large lines go out a few
// per batch.
func TestLogBatchSplitsOnBytes(t *testing.T) {
	srv := &batchServer{}
	s := openBatchSink(t, srv)
	big := strings.Repeat("x", 100<<10)
	for i := 0; i < 5; i++ {
		if err := s.Send(&agentv1.LogLine{Message: big}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	lines, batches, _ := srv.received()
	if len(lines) != 5 || batches != 3 {
		t.Errorf("got %d lines in %d batches, want 5 in 3 (two per 256 KiB)", len(lines), batches)
	}
}

// When the batch stream ends mid-task, the sink re-opens it as a resumed
// batch stream and the task's later lines arrive after the earlier ones.
func TestLogBatchStreamResumesAfterItEnds(t *testing.T) {
	srv := &batchServer{endFirstAfter: 1}
	s := openBatchSink(t, srv)
	sendLines(t, s, "a", logBatchLines) // one full batch; the server then ends the stream
	waitStreams(t, srv, 1)
	sendLinesUntilResumed(t, s, srv)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	lines, _, lineStreams := srv.received()
	if lineStreams != 0 {
		t.Errorf("the resume fell back to StreamLogs %d times, want none", lineStreams)
	}
	if len(lines) < logBatchLines || lines[len(lines)-1] != "last" {
		t.Errorf("got %d lines ending %q, want the first batch and the last line", len(lines), lines[len(lines)-1])
	}
}

// A resume that reaches an older replica, which does not know the batch RPC,
// goes on StreamLogs, and the sink stays there.
func TestLogBatchResumeFallsBackToStreamLogs(t *testing.T) {
	srv := &batchServer{endFirstAfter: 1, oldOnResume: true}
	s := openBatchSink(t, srv)
	sendLines(t, s, "a", logBatchLines)
	waitStreams(t, srv, 1)
	sendLinesUntilResumed(t, s, srv)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	lines, _, lineStreams := srv.received()
	if lineStreams != 1 || lines[len(lines)-1] != "last" {
		t.Errorf("line streams = %d, last line %q; want the resume on StreamLogs with the last line", lineStreams, lines[len(lines)-1])
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.batches {
		t.Error("the sink should stay on StreamLogs after an older replica refused the batches")
	}
}

func sendLines(t *testing.T, s *grpcLogSink, msg string, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		if err := s.Send(&agentv1.LogLine{Message: msg}); err != nil {
			t.Fatal(err)
		}
	}
}

func waitStreams(t *testing.T, srv *batchServer, n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, b, _ := srv.received(); b >= n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the first batch never arrived")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// sendLinesUntilResumed keeps the task printing until a re-opened stream is
// in service, then sends "last".
func sendLinesUntilResumed(t *testing.T, s *grpcLogSink, srv *batchServer) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		sendLines(t, s, "b", 1)
		s.mu.Lock()
		resumed := s.stream != nil && s.cancelStream != nil && s.reopenDone == nil && srvStreams(srv) > 1
		s.mu.Unlock()
		if resumed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the log stream was never re-opened")
		}
		time.Sleep(20 * time.Millisecond)
	}
	sendLines(t, s, "last", 1)
}

func srvStreams(srv *batchServer) int {
	srv.mu.Lock()
	defer srv.mu.Unlock()
	return srv.streams
}
