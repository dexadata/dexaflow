package domain

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"
)

// TaskTypeRemote is a task the engine runtime runs (ADR 0126 item 2, ADR
// 0130): it submits work to an external system (a warehouse statement, an
// HTTP request or a job) and follows it from short pokes that end in a
// reschedule, so it holds no pod while the work runs. Experimental: refused
// at register unless the operator enables experimental.engine
// (CheckEngineTasks).
const TaskTypeRemote TaskType = "remote"

// The bounds of a remote task's spec (ADR 0130 item 1).
const (
	// MaxRemoteSQLBytes bounds a statement, the same bound as a stream's
	// inline SQL.
	MaxRemoteSQLBytes = 256 << 10
	// MaxRemotePayloadBytes bounds an HTTP body and a job's parameters.
	MaxRemotePayloadBytes = 64 << 10
	// MinRemotePollIntervalSeconds is the shortest wait between two pokes.
	// Each poke starts a pod, so the floor bounds the pod creates a remote
	// task can ask for: 1,000 tasks at a 5 s wait would need 200 creates a
	// second, four times the dispatch client's QPS (ADR 0130 item 13).
	MinRemotePollIntervalSeconds = 30
	// MaxRemotePollIntervalSeconds is the longest wait between two pokes,
	// one day.
	MaxRemotePollIntervalSeconds = 24 * 60 * 60
	// DefaultRemotePollIntervalSeconds is the wait when the task sets none.
	DefaultRemotePollIntervalSeconds = 60
	// DefaultRemotePollBackoff is how many intervals the wait grows to when
	// the task sets no cap, so many waiting tasks do not start a pod each
	// interval (ADR 0130 item 1).
	DefaultRemotePollBackoff = 10
	// DefaultRemoteAttachSeconds is how long the first pod follows the job
	// in process before it detaches (ADR 0130 item 4): most warehouse
	// statements end within two minutes and then cost one pod, no
	// reschedule.
	DefaultRemoteAttachSeconds = 120
	// MaxRemoteAttachSeconds bounds attach_seconds to an hour: past that a
	// held pod costs more than the pokes it saves.
	MaxRemoteAttachSeconds = 60 * 60
	// DefaultRemoteTimeoutSeconds is the job's limit when the task sets
	// none, one day (ADR 0130 item 1): an unset timeout never means
	// forever.
	DefaultRemoteTimeoutSeconds = 24 * 60 * 60
	// MaxRemoteTimeoutSeconds is the longest timeout, thirty days: the task
	// state store keeps the handle that long (ADR 0124), and a wait that
	// outlives its handle could neither poll nor cancel the job.
	MaxRemoteTimeoutSeconds = 30 * 24 * 60 * 60
)

// The poke schedule of ADR 0130 item 5.
const (
	// RemotePokeJitter is the largest share a poke's wait is shortened
	// by, so tasks submitted together spread out instead of poking in a
	// herd.
	RemotePokeJitter = 0.2
	// RemotePokeBucket is the boundary a poke time is moved down to: the
	// scheduler's 1 s tick. A wider bucket gathers more pokes in one tick,
	// which pays only once one statement redispatches them all (ADR 0130
	// item 7); with one statement per task instance, 5 s buckets put 10,000
	// tasks at a fixed minute in one tick of five and tripled the tick p95
	// (item 13).
	RemotePokeBucket = time.Second
)

// RemoteSpec is a remote task's dag.json `remote` property (ADR 0130 item
// 1): the connection of the external system and exactly one action. It
// carries a connection id, never a credential.
type RemoteSpec struct {
	// ConnID is the managed connection of the external system; its
	// conn_type picks the remote connector (ADR 0129).
	ConnID string `json:"conn_id"`
	// SQL is a statement the warehouse runs.
	SQL string `json:"sql,omitempty"`
	// HTTP is a request to the connection's host.
	HTTP *RemoteHTTP `json:"http,omitempty"`
	// Job is a JSON object the connector defines, such as a job id and its
	// parameters.
	Job json.RawMessage `json:"job,omitempty"`
	// PollIntervalSeconds is the wait after the first poll; nil is
	// DefaultRemotePollIntervalSeconds.
	PollIntervalSeconds *int `json:"poll_interval_seconds,omitempty"`
	// MaxPollIntervalSeconds caps the wait as it doubles; nil is ten times
	// the interval, at most a day. Equal to the interval keeps it fixed.
	MaxPollIntervalSeconds *int `json:"max_poll_interval_seconds,omitempty"`
	// TimeoutSeconds is how long the job may run from its first submit; nil
	// is DefaultRemoteTimeoutSeconds.
	TimeoutSeconds *int `json:"timeout_seconds,omitempty"`
	// CancelOnStop is whether a stop cancels the job; nil is true.
	CancelOnStop *bool `json:"cancel_on_stop,omitempty"`
	// AttachSeconds is how long the first pod follows the job in process
	// before it detaches; nil is DefaultRemoteAttachSeconds and 0 detaches
	// right after the submit.
	AttachSeconds *int `json:"attach_seconds,omitempty"`
	// HoldPoolSlot keeps the task's pool slot while it waits with no pod,
	// so a pool bounds the jobs running in the external system and not only
	// the pods (ADR 0130 item 11).
	HoldPoolSlot bool `json:"hold_pool_slot,omitempty"`
}

// RemoteHTTP is the request of an http action. Endpoint is a path under
// the connection's host, so a DAG cannot point the task at another host;
// credentials come from the connection, never from Headers.
type RemoteHTTP struct {
	// Method is GET, POST, PUT, PATCH or DELETE; empty is GET.
	Method   string            `json:"method,omitempty"`
	Endpoint string            `json:"endpoint"`
	Headers  map[string]string `json:"headers,omitempty"`
	Body     string            `json:"body,omitempty"`
}

// remoteMethods are the methods an http action may use.
var remoteMethods = []string{http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete}

// remoteCredentialHeaders are the headers that carry credentials: they come
// from the connection, and a value in dag.json would put a secret in the
// DAG's artifact.
var remoteCredentialHeaders = []string{"authorization", "proxy-authorization", "cookie"}

// PollIntervals returns the interval and the cap with the defaults of ADR
// 0130 item 1 filled in: the interval defaults to 60 seconds and the cap to
// ten times the interval, at most a day. A cap equal to the interval keeps
// the wait fixed.
func (r RemoteSpec) PollIntervals() (interval, maxInterval int) {
	interval = DefaultRemotePollIntervalSeconds
	if r.PollIntervalSeconds != nil {
		interval = *r.PollIntervalSeconds
	}
	maxInterval = min(interval*DefaultRemotePollBackoff, MaxRemotePollIntervalSeconds)
	if r.MaxPollIntervalSeconds != nil {
		maxInterval = *r.MaxPollIntervalSeconds
	}
	return interval, maxInterval
}

// PollWaitSeconds is the wait after the n-th poll, counted from 0:
// min(interval x 2^n, max). It doubles in a loop that stops at the cap, so
// a large n costs at most log2(max/interval) steps and never overflows.
func (r RemoteSpec) PollWaitSeconds(n int) int {
	interval, maxInterval := r.PollIntervals()
	wait := interval
	for i := 0; i < n && wait < maxInterval; i++ {
		wait *= 2
	}
	return min(wait, maxInterval)
}

// EffectiveAttachSeconds is attach_seconds with its default filled in.
func (r RemoteSpec) EffectiveAttachSeconds() int {
	if r.AttachSeconds == nil {
		return DefaultRemoteAttachSeconds
	}
	return *r.AttachSeconds
}

// EffectiveTimeoutSeconds is timeout_seconds with its default filled in.
func (r RemoteSpec) EffectiveTimeoutSeconds() int {
	if r.TimeoutSeconds == nil {
		return DefaultRemoteTimeoutSeconds
	}
	return *r.TimeoutSeconds
}

// AttachedPollWait is the wait between two polls while the first pod is
// attached, elapsed after the submit: 5 s for the first 30 s, when short
// statements end, then 10 s (ADR 0130 item 4). A poll in process costs one
// request to the external system and no write to the control plane.
func AttachedPollWait(elapsed time.Duration) time.Duration {
	if elapsed < 30*time.Second {
		return 5 * time.Second
	}
	return 10 * time.Second
}

// NextPokeAt is when the poke after the n-th poll falls due, for a uniform
// draw u in [0, 1): the wait of PollWaitSeconds(n) shortened by up to
// RemotePokeJitter, then moved down to a RemotePokeBucket boundary. Both
// steps only shorten the wait, so the wait stays the maximum staleness of
// the job's status (ADR 0130 item 5). u outside [0, 1) is clamped. Pure,
// so the caller owns the random source and the clock.
func (r RemoteSpec) NextPokeAt(now time.Time, n int, u float64) time.Time {
	u = min(max(u, 0), 1)
	wait := time.Duration(float64(r.PollWaitSeconds(n)) * float64(time.Second) * (1 - RemotePokeJitter*u))
	return now.Add(wait).Truncate(RemotePokeBucket)
}

// meanPokeWaitSeconds is the mean wait of NextPokeAt once the wait reaches
// maxInterval: the mean jitter shortens it by half of RemotePokeJitter and
// the bucket by half a bucket.
func meanPokeWaitSeconds(maxInterval int) float64 {
	return float64(maxInterval)*(1-RemotePokeJitter/2) - RemotePokeBucket.Seconds()/2
}

// RemotePokeWarnRate is the sustained poke rate, in pod creates a second,
// above which register warns about a DAG's remote tasks (ADR 0130 item 13).
// Every poke not taken by a warm worker is a pod create and a delete, and
// the cluster profile's dispatch client allows 50 requests a second for the
// whole installation, so one DAG past a tenth of it crowds out every other
// task's pods.
const RemotePokeWarnRate = 5.0

// remoteRunsAssumed is the number of runs at once the poke rate counts when
// the DAG sets no max_active_runs: the default the repository fills in.
const remoteRunsAssumed = 16

// RemotePokeRate is the pod creates a second that the DAG's remote tasks
// ask for once their waits reach the cap: one poke per task per mean
// jittered wait (meanPokeWaitSeconds), times the runs that may be active at once
// (max_active_runs, 16 when unset). It is the steady state of a long job;
// the first polls of a fresh run come faster, while the wait doubles up to
// the cap.
func (d *DAGSpec) RemotePokeRate() float64 {
	perRun := 0.0
	for _, t := range d.Tasks {
		if t.Type != TaskTypeRemote || t.Remote == nil {
			continue
		}
		_, maxInterval := t.Remote.PollIntervals()
		if mean := meanPokeWaitSeconds(maxInterval); mean > 0 {
			perRun += 1 / mean
		}
	}
	runs := d.MaxActiveRuns
	if runs <= 0 {
		runs = remoteRunsAssumed
	}
	return perRun * float64(runs)
}

// RemotePokeWarning is the warning register returns when the DAG's remote
// tasks would poke faster than RemotePokeWarnRate, or "" when they would
// not. It warns and never refuses: the rate is an upper bound, reached only
// when every run is active and every job is long.
func (d *DAGSpec) RemotePokeWarning() string {
	rate := d.RemotePokeRate()
	// The rate is a sum of reciprocals, so a DAG exactly at the limit can
	// land a rounding error above it; that DAG is not warned.
	if rate <= RemotePokeWarnRate+1e-9 {
		return ""
	}
	return fmt.Sprintf("the remote tasks of this DAG can start %.1f poke pods a second once their waits reach max_poll_interval_seconds "+
		"(one per task per mean jittered wait, across max_active_runs runs), more than %.0f: each poke is a pod create and a delete, which share the "+
		"dispatch client's request rate with every other task; raise max_poll_interval_seconds or lower max_active_runs "+
		"(ADR 0130 item 13)", rate, RemotePokeWarnRate)
}

// CancelsOnStop reports whether a stop cancels the job (ADR 0130 item 10).
func (r RemoteSpec) CancelsOnStop() bool { return r.CancelOnStop == nil || *r.CancelOnStop }

// RemoteJSON is the remote spec the agent hands the engine for task t (ADR
// 0130 item 12), one JSON object; nil for a task that is not a remote task.
func (t TaskSpec) RemoteJSON() ([]byte, error) {
	if t.Remote == nil {
		return nil, nil
	}
	b, err := json.Marshal(t.Remote)
	if err != nil {
		return nil, fmt.Errorf("encoding the remote spec of task %q: %w", t.TaskID, err)
	}
	return b, nil
}

// validateRemotes checks what the schema cannot say about the remote tasks:
// the property on its type only, one action, the bounds, an endpoint under
// the connection's host, no credential header, and a connection the task
// declares. It runs in O(tasks x (declared connections + headers)).
func (d *DAGSpec) validateRemotes() error {
	for _, t := range d.Tasks {
		if t.Type != TaskTypeRemote {
			if t.Remote != nil {
				return fmt.Errorf("task %q has remote but type %q; only a remote task carries a remote", t.TaskID, t.Type)
			}
			continue
		}
		if t.Remote == nil {
			return fmt.Errorf("remote task %q has no remote", t.TaskID)
		}
		if err := t.Remote.validate(); err != nil {
			return fmt.Errorf("remote task %q: %w", t.TaskID, err)
		}
		declared := t.Connections
		if len(declared) == 0 {
			declared = d.Connections
		}
		if !slices.Contains(declared, t.Remote.ConnID) {
			return fmt.Errorf("remote task %q uses connection %q, which neither the task nor the DAG declare under connections",
				t.TaskID, t.Remote.ConnID)
		}
	}
	return nil
}

func (r *RemoteSpec) validate() error {
	if r.ConnID == "" {
		return fmt.Errorf("conn_id is empty")
	}
	actions := 0
	for _, set := range []bool{r.SQL != "", r.HTTP != nil, r.Job != nil} {
		if set {
			actions++
		}
	}
	if actions != 1 {
		return fmt.Errorf("remote needs exactly one of sql, http or job")
	}
	if len(r.SQL) > MaxRemoteSQLBytes {
		return fmt.Errorf("sql is longer than %d bytes", MaxRemoteSQLBytes)
	}
	if r.Job != nil {
		if len(r.Job) > MaxRemotePayloadBytes {
			return fmt.Errorf("job is longer than %d bytes", MaxRemotePayloadBytes)
		}
		if t := bytes.TrimSpace(r.Job); len(t) == 0 || t[0] != '{' {
			return fmt.Errorf("job must be a JSON object")
		}
	}
	if r.HTTP != nil {
		if err := r.HTTP.validate(); err != nil {
			return err
		}
	}
	return r.validatePoll()
}

func (h *RemoteHTTP) validate() error {
	if h.Method != "" && !slices.Contains(remoteMethods, h.Method) {
		return fmt.Errorf("http.method %q is not GET, POST, PUT, PATCH or DELETE", h.Method)
	}
	// A path: one leading slash, and neither a second one nor a backslash
	// after it, which some clients read as the start of a host.
	if !strings.HasPrefix(h.Endpoint, "/") || strings.HasPrefix(h.Endpoint[1:], "/") ||
		strings.HasPrefix(h.Endpoint[1:], `\`) || strings.Contains(h.Endpoint, "://") {
		return fmt.Errorf("http.endpoint must be a path under the connection's host, starting with a single /; got %q", h.Endpoint)
	}
	for _, name := range sortedKeys(h.Headers) {
		if !validHeaderName(name) {
			return fmt.Errorf("http.headers has an invalid name %q", name)
		}
		if slices.Contains(remoteCredentialHeaders, strings.ToLower(name)) {
			return fmt.Errorf("http.headers sets %q, which comes from the connection: credentials never go in dag.json", name)
		}
		if strings.ContainsAny(h.Headers[name], "\r\n") {
			return fmt.Errorf("http.headers %q has a line break", name)
		}
	}
	if len(h.Body) > MaxRemotePayloadBytes {
		return fmt.Errorf("http.body is longer than %d bytes", MaxRemotePayloadBytes)
	}
	return nil
}

func (r *RemoteSpec) validatePoll() error {
	if v := r.PollIntervalSeconds; v != nil && (*v < MinRemotePollIntervalSeconds || *v > MaxRemotePollIntervalSeconds) {
		return fmt.Errorf("poll_interval_seconds must be between %d and %d", MinRemotePollIntervalSeconds, MaxRemotePollIntervalSeconds)
	}
	if v := r.MaxPollIntervalSeconds; v != nil {
		interval, _ := r.PollIntervals()
		if *v < interval || *v > MaxRemotePollIntervalSeconds {
			return fmt.Errorf("max_poll_interval_seconds must be between poll_interval_seconds (%d) and %d", interval, MaxRemotePollIntervalSeconds)
		}
	}
	if v := r.TimeoutSeconds; v != nil && (*v < 1 || *v > MaxRemoteTimeoutSeconds) {
		return fmt.Errorf("timeout_seconds must be between 1 and %d, the task state store's retention", MaxRemoteTimeoutSeconds)
	}
	if v := r.AttachSeconds; v != nil && (*v < 0 || *v > MaxRemoteAttachSeconds) {
		return fmt.Errorf("attach_seconds must be between 0 and %d", MaxRemoteAttachSeconds)
	}
	return nil
}

// validHeaderName reports whether name is an HTTP field name token (RFC
// 9110 section 5.1).
func validHeaderName(name string) bool {
	if name == "" {
		return false
	}
	for _, c := range []byte(name) {
		if !isTokenChar(c) {
			return false
		}
	}
	return true
}

func isTokenChar(c byte) bool {
	letter := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
	digit := c >= '0' && c <= '9'
	return letter || digit || strings.IndexByte("!#$%&'*+-.^_`|~", c) >= 0
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
