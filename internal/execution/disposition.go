package execution

// Disposition is the typed outcome of a dispatch attempt, returned by
// Executor.Execute so the scheduler can act on WHY a dispatch failed without
// reaching into Kubernetes error types itself. Classification lives on the
// execution layer — the only layer that knows how a given runtime signals
// backpressure — and travels up the seam as this enum (ADR 0051 Phase 4).
type Disposition int

const (
	// Dispatched means the task was handed to the runtime (a pod created, an agent
	// subprocess started). It is not a terminal outcome: the task's real result
	// arrives asynchronously over gRPC. It is the zero value, so a Request that
	// never touches classification reads as a clean hand-off.
	Dispatched Disposition = iota
	// Backpressure is transient cluster backpressure from the Kubernetes apiserver
	// — a ResourceQuota 403 or an API Priority & Fairness 429 — that clears once
	// the cluster has headroom again. The scheduler backs the task off and
	// re-offers it indefinitely, never counting it against the dispatch-attempt
	// budget and never driving the task to dispatch_failed: the cluster asking
	// Dexaflow to slow down is not the user's task failing.
	Backpressure
	// Rejected is a permanent dispatch failure that will not clear on its own: an
	// invalid image, an RBAC denial, an admission-webhook rejection, a bad spec,
	// or any error the classifier does not recognize (including every error a Lite
	// subprocess executor can return). The scheduler keeps the historical
	// bounded-backoff → dispatch_failed behavior (ADR 0031 Amendment A).
	Rejected
	// Deferred means the dispatch was never attempted: the control plane's own
	// buffered dispatch queue was full (or shutting down), or the Kubernetes
	// client's own rate limiter refused the request before sending it. Nothing reached the
	// runtime, so the scheduler leaves the task scheduled for a later tick and
	// records nothing: no backoff, no dispatch-attempt increment, no
	// dispatch_failed. It is local backpressure, not a failed dispatch.
	Deferred
	// Refused is a permanent "this task may not run here" decided before the
	// runtime is called, such as a task larger than its size under an operator
	// resource unit (ADR 0066 §3). A retry cannot change the verdict, so the
	// scheduler fails the task on the first attempt, with the message as its
	// reason, and spends no dispatch retries on it. Unlike Rejected, which also
	// covers errors that clear on retry, Refused is never retried.
	Refused
	// Unavailable means the Kubernetes API could not take the request: a 503,
	// a 504, a 500 (such as a fail-closed admission webhook that is down), a
	// connection refused or reset, or the client deadline (#1606). That is a
	// control plane outage (an upgrade, an etcd leader change), not a verdict
	// on the task, so the scheduler re-offers it without spending the
	// dispatch-attempt budget. Unlike Backpressure it is bounded: the task
	// fails as dispatch_failed once the API has been unavailable to it for
	// longer than the scheduler's window (ADR 0093). The create may have
	// reached the apiserver before the response was lost; retrying is still
	// safe because the re-offer and every dispatch bump the attempt epoch,
	// which fences a pod the lost create left behind: its agent's RUNNING
	// report is refused before user code starts.
	Unavailable
)

// String renders the disposition for logs and error notes.
func (d Disposition) String() string {
	switch d {
	case Dispatched:
		return "dispatched"
	case Backpressure:
		return "backpressure"
	case Rejected:
		return "rejected"
	case Deferred:
		return "deferred"
	case Refused:
		return "refused"
	case Unavailable:
		return "unavailable"
	default:
		return "unknown"
	}
}
