package agentrpc

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dexadata/dexaflow/internal/auth"
	agentv1 "github.com/dexadata/dexaflow/proto/agent/v1"
)

// exchangeEvent is one RecordTokenExchange call.
type exchangeEvent struct {
	tenantID, outcome string
	fields            map[string]string
}

type fakeExchangeAuditor struct{ events []exchangeEvent }

func (f *fakeExchangeAuditor) RecordTokenExchange(_ context.Context, tenantID, outcome string, fields map[string]string) error {
	f.events = append(f.events, exchangeEvent{tenantID, outcome, fields})
	return nil
}

// TestExchangeTokenIsAudited (#2690): an exchange whose pod resolved to an
// identity leaves an audit row in that identity's tenant, success or refusal.
// One refused before that is only logged, so junk tokens cannot grow the log.
func TestExchangeTokenIsAudited(t *testing.T) {
	cases := map[string]struct {
		reviewErr, resolveErr error
		ceiling               time.Duration
		warm                  bool
		wantOutcome           string
	}{
		"success":          {wantOutcome: "success"},
		"warm success":     {warm: true, wantOutcome: "success"},
		"past the ceiling": {ceiling: time.Nanosecond, wantOutcome: "past_credential_lifetime"},
		"review refused":   {reviewErr: errors.New("wrong audience")},
		"resolve failed":   {resolveErr: errors.New("no task instance")},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			srv, a := newServer(&fakeStore{})
			warm := auth.AgentIdentity{TenantID: "acme", Scope: auth.ScopeWarmWorker, WorkerID: "w-1", DagVersionID: "dv-1"}
			res := &originResolver{fakeResolver: fakeResolver{id: testIdentity(), warmID: warm, err: tc.resolveErr}, since: time.Now().Add(-time.Hour)}
			pod := reviewedPod()
			if tc.warm {
				pod.ServiceAccount = "warm"
			}
			srv.SetTokenExchange(&fakeReviewer{pod: pod, err: tc.reviewErr}, res, a, time.Hour, true)
			if tc.ceiling > 0 {
				srv.maxAttemptLifetime = tc.ceiling
			}
			audit := &fakeExchangeAuditor{}
			srv.SetTokenExchangeAuditor(audit)

			_, _ = srv.ExchangeToken(ctxWithBootstrap("projected"), &agentv1.ExchangeTokenRequest{})
			if tc.wantOutcome == "" {
				if len(audit.events) != 0 {
					t.Errorf("audit events = %+v, want none before an identity is resolved", audit.events)
				}
				return
			}
			if len(audit.events) != 1 {
				t.Fatalf("audit events = %+v, want one", audit.events)
			}
			ev := audit.events[0]
			if ev.outcome != tc.wantOutcome || ev.tenantID != "acme" || ev.fields["namespace"] != "leoflow" {
				t.Errorf("event = %+v, want outcome %q in tenant acme for the reviewed pod", ev, tc.wantOutcome)
			}
			if tc.warm {
				if ev.fields["worker_id"] != "w-1" || ev.fields["task_instance_id"] != "" {
					t.Errorf("warm fields = %v, want the worker and no task instance", ev.fields)
				}
			} else if ev.fields["task_instance_id"] != "ti-1" || ev.fields["try_number"] != "1" {
				t.Errorf("fields = %v, want the task instance", ev.fields)
			}
		})
	}
}

// blockingExchangeAuditor answers only when its context ends.
type blockingExchangeAuditor struct{ deadline bool }

func (b *blockingExchangeAuditor) RecordTokenExchange(ctx context.Context, _, _ string, _ map[string]string) error {
	_, b.deadline = ctx.Deadline()
	<-ctx.Done()
	return ctx.Err()
}

// TestExchangeAuditCannotFailTheExchange: a hung audit write delays an
// exchange by at most exchangeAuditTimeout, on its own deadline, and the
// exchange still answers with a token even when the call's context is done.
func TestExchangeAuditCannotFailTheExchange(t *testing.T) {
	srv, a := newServer(&fakeStore{})
	srv.SetTokenExchange(&fakeReviewer{pod: reviewedPod()}, &fakeResolver{id: testIdentity()}, a, time.Hour, true)
	audit := &blockingExchangeAuditor{}
	srv.SetTokenExchangeAuditor(audit)

	start := time.Now()
	resp, err := srv.ExchangeToken(ctxWithBootstrap("projected"), &agentv1.ExchangeTokenRequest{})
	if err != nil || resp.GetAgentToken() == "" {
		t.Fatalf("ExchangeToken = %v, %v; want a token", resp, err)
	}
	if !audit.deadline {
		t.Error("the audit write must run under its own deadline")
	}
	if took := time.Since(start); took > exchangeAuditTimeout+time.Second {
		t.Errorf("exchange took %s, want at most about %s", took, exchangeAuditTimeout)
	}
}
