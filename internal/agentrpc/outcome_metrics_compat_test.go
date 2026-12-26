package agentrpc

import (
	"testing"

	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// previousReportStateRequest is ReportStateRequest as the release before the
// outcome metrics knew it: the same descriptor without the metrics field and
// its message. buf breaking keeps every other field as it was, so this is
// what an agent or a server of that release encodes and decodes.
func previousReportStateRequest(t *testing.T) protoreflect.MessageType {
	t.Helper()
	fdp := protodesc.ToFileDescriptorProto(agentv1.File_agent_proto)
	kept := make([]*descriptorpb.DescriptorProto, 0, len(fdp.GetMessageType()))
	for _, m := range fdp.GetMessageType() {
		switch m.GetName() {
		case "TaskOutcomeMetrics":
			continue
		case "ReportStateRequest":
			var fields []*descriptorpb.FieldDescriptorProto
			for _, f := range m.GetField() {
				if f.GetName() != "metrics" {
					fields = append(fields, f)
				}
			}
			if len(fields) != len(m.GetField())-1 {
				t.Fatal("ReportStateRequest has no metrics field to remove")
			}
			m.Field = fields
		}
		kept = append(kept, m)
	}
	fdp.MessageType = kept
	fd, err := protodesc.NewFile(fdp, protoRegistryWithoutAgent(t))
	if err != nil {
		t.Fatalf("building the previous descriptor: %v", err)
	}
	return dynamicpb.NewMessageType(fd.Messages().ByName("ReportStateRequest"))
}

// protoRegistryWithoutAgent resolves the agent proto's imports (timestamp,
// struct) without the agent file itself, which the previous descriptor
// replaces.
func protoRegistryWithoutAgent(t *testing.T) protodesc.Resolver {
	t.Helper()
	files := new(protoregistry.Files)
	imports := agentv1.File_agent_proto.Imports()
	for i := range imports.Len() {
		if err := files.RegisterFile(imports.Get(i).FileDescriptor); err != nil {
			t.Fatal(err)
		}
	}
	return files
}

// A new agent's report, metrics included, decodes on a previous server with
// every field it knows intact; the metrics are an unknown field it ignores.
func TestNewAgentReportDecodesOnAPreviousServer(t *testing.T) {
	rows := int64(5)
	sent := &agentv1.ReportStateRequest{
		State: agentv1.TaskState_TASK_STATE_FAILED, ExitCode: 3, ErrorMessage: "boom",
		OccurredAt: timestamppb.Now(), Final: true,
		Metrics: &agentv1.TaskOutcomeMetrics{RowsRead: &rows},
	}
	wire, err := proto.Marshal(sent)
	if err != nil {
		t.Fatal(err)
	}

	old := previousReportStateRequest(t).New()
	if err := proto.Unmarshal(wire, old.Interface()); err != nil {
		t.Fatalf("a previous server cannot decode the new report: %v", err)
	}

	fields := old.Descriptor().Fields()
	if got := old.Get(fields.ByName("state")).Enum(); got != protoreflect.EnumNumber(sent.GetState()) {
		t.Errorf("state = %v, want %v", got, sent.GetState())
	}
	if got := old.Get(fields.ByName("exit_code")).Int(); got != 3 {
		t.Errorf("exit_code = %d, want 3", got)
	}
	if got := old.Get(fields.ByName("error_message")).String(); got != "boom" {
		t.Errorf("error_message = %q", got)
	}
	if !old.Get(fields.ByName("final")).Bool() {
		t.Error("final was lost")
	}
	if len(old.GetUnknown()) == 0 {
		t.Error("the metrics did not arrive as an unknown field")
	}
}

// A previous agent's report decodes on the new server as a report with no
// metrics, so the server records the state alone, as before.
func TestPreviousAgentReportDecodesWithoutMetrics(t *testing.T) {
	old := previousReportStateRequest(t).New()
	fields := old.Descriptor().Fields()
	old.Set(fields.ByName("state"), protoreflect.ValueOfEnum(protoreflect.EnumNumber(agentv1.TaskState_TASK_STATE_SUCCESS)))
	old.Set(fields.ByName("exit_code"), protoreflect.ValueOfInt32(0))
	wire, err := proto.Marshal(old.Interface())
	if err != nil {
		t.Fatal(err)
	}

	var got agentv1.ReportStateRequest
	if err := proto.Unmarshal(wire, &got); err != nil {
		t.Fatalf("the new server cannot decode a previous report: %v", err)
	}
	if got.GetState() != agentv1.TaskState_TASK_STATE_SUCCESS || got.GetMetrics() != nil {
		t.Fatalf("decoded %v, want a SUCCESS without metrics", &got)
	}
	store := &metricsStore{}
	sendReport(t, store, &got)
	if len(store.metrics) != 0 || len(store.reported) != 1 {
		t.Errorf("metrics %v, reported %v; want the state alone", store.metrics, store.reported)
	}
}
