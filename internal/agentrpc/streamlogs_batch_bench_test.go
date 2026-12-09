package agentrpc

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/dexadata/dexaflow/internal/logs"
	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// discardSink opens writers that keep nothing.
type discardSink struct{}

func (discardSink) Open(logs.Ref) (logs.LogWriter, error) { return discardWriter{}, nil }

// BenchmarkStreamLogsChattyTask is the control plane's cost per log line of a
// chatty task, over an in-memory gRPC connection: lines sends one LogLine per
// message on StreamLogs, as agents before #2328 do; batches sends them 100 per
// LogBatch on StreamLogBatches. b.N is the number of lines.
func BenchmarkStreamLogsChattyTask(b *testing.B) {
	line := &agentv1.LogLine{Time: timestamppb.Now(), Message: "INFO processed batch 42 of 1000 in 12ms", Stream: "stdout"}
	for _, mode := range []string{"lines", "batches"} {
		b.Run(mode, func(b *testing.B) {
			srv, a := newServer(&fakeStore{})
			srv.SetLogSink(discardSink{})
			conn := serveLogsBench(b, srv)
			token, err := a.IssueAgentToken(testIdentity(), time.Hour)
			if err != nil {
				b.Fatal(err)
			}
			ctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+token)
			client := agentv1.NewAgentServiceClient(conn)
			b.ReportAllocs()
			b.ResetTimer()
			if mode == "lines" {
				stream, serr := client.StreamLogs(ctx)
				if serr != nil {
					b.Fatal(serr)
				}
				for i := 0; i < b.N; i++ {
					if serr := stream.Send(line); serr != nil {
						b.Fatal(serr)
					}
				}
				finish(b, stream.CloseSend, func() error { _, rerr := stream.Recv(); return rerr })
				return
			}
			stream, err := client.StreamLogBatches(ctx)
			if err != nil {
				b.Fatal(err)
			}
			batch := &agentv1.LogBatch{}
			for i := 0; i < b.N; i++ {
				batch.Lines = append(batch.Lines, line)
				if len(batch.Lines) == 100 || i == b.N-1 {
					if err := stream.Send(batch); err != nil {
						b.Fatal(err)
					}
					batch = &agentv1.LogBatch{}
				}
			}
			finish(b, stream.CloseSend, func() error { _, err := stream.Recv(); return err })
		})
	}
}

// finish half-closes a log stream and waits for the server to end it, so the
// measured time covers every line the server handled.
func finish(b *testing.B, closeSend func() error, recv func() error) {
	b.Helper()
	if err := closeSend(); err != nil {
		b.Fatal(err)
	}
	if err := recv(); !errors.Is(err, io.EOF) {
		b.Fatalf("stream end = %v, want EOF", err)
	}
}
