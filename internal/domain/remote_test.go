package domain

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"
)

// remoteDAG is a DAG with one remote task that declares its connection.
func remoteDAG(r *RemoteSpec) *DAGSpec {
	return &DAGSpec{
		SchemaVersion: "1.0", DagID: "orchestrate", DagVersion: "v1", Image: "img:v1",
		Tasks: []TaskSpec{{
			TaskID: "load_sales", Type: TaskTypeRemote, Connections: []string{"warehouse"}, Remote: r,
		}},
	}
}

func sqlRemote() *RemoteSpec {
	return &RemoteSpec{ConnID: "warehouse", SQL: "insert into sales select * from staging"}
}

func intPtr(v int) *int { return &v }

// A remote task passes the full validation, schema included, with each
// action and setting (ADR 0130 item 1).
func TestRemoteIsAccepted(t *testing.T) {
	no := false
	cases := map[string]func(*RemoteSpec){
		"sql": func(*RemoteSpec) {},
		"http": func(r *RemoteSpec) {
			r.SQL, r.HTTP = "", &RemoteHTTP{Method: "POST", Endpoint: "/v1/exports", Headers: map[string]string{"Content-Type": "application/json"}, Body: `{"table":"sales"}`}
		},
		"http without method": func(r *RemoteSpec) { r.SQL, r.HTTP = "", &RemoteHTTP{Endpoint: "/status"} },
		"job": func(r *RemoteSpec) {
			r.SQL, r.Job = "", json.RawMessage(`{"job_id": 42, "params": {"day": "2026-12-26"}}`)
		},
		"poll settings": func(r *RemoteSpec) {
			r.PollIntervalSeconds, r.MaxPollIntervalSeconds = intPtr(30), intPtr(600)
		},
		"max equal to the interval": func(r *RemoteSpec) {
			r.PollIntervalSeconds, r.MaxPollIntervalSeconds = intPtr(120), intPtr(120)
		},
		"max over the default interval": func(r *RemoteSpec) { r.MaxPollIntervalSeconds = intPtr(60) },
		"longest interval":              func(r *RemoteSpec) { r.PollIntervalSeconds = intPtr(MaxRemotePollIntervalSeconds) },
		"timeout":                       func(r *RemoteSpec) { r.TimeoutSeconds = intPtr(3600) },
		"no cancel on stop":             func(r *RemoteSpec) { r.CancelOnStop = &no },
		"hold the pool slot":            func(r *RemoteSpec) { r.HoldPoolSlot = true },
		"attach":                        func(r *RemoteSpec) { r.AttachSeconds = intPtr(300) },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			r := sqlRemote()
			mutate(r)
			if err := remoteDAG(r).Validate(); err != nil {
				t.Fatalf("Validate() = %v, want nil", err)
			}
		})
	}
}

// The DAG level connections declare the remote task's connection too
// (ADR 0045: a task with no list inherits the DAG's).
func TestRemoteConnectionDeclaredByTheDAG(t *testing.T) {
	spec := remoteDAG(sqlRemote())
	spec.Tasks[0].Connections = nil
	spec.Connections = []string{"warehouse"}
	if err := spec.Validate(); err != nil {
		t.Fatalf("Validate() = %v, want nil", err)
	}
}

// Each refusal names the task and the field, in the words of dag.json
// (ADR 0130 item 1).
func TestRemoteIsRefused(t *testing.T) {
	cases := map[string]struct {
		mutate func(*DAGSpec)
		want   string
	}{
		"no remote": {func(d *DAGSpec) { d.Tasks[0].Remote = nil }, `remote task "load_sales" has no remote`},
		"remote on another type": {func(d *DAGSpec) { d.Tasks[0].Type = TaskTypeBash },
			`task "load_sales" has remote but type "bash"`},
		"no connection": {func(d *DAGSpec) { d.Tasks[0].Remote.ConnID = "" }, "conn_id is empty"},
		"undeclared connection": {func(d *DAGSpec) { d.Tasks[0].Connections = []string{"other"} },
			`uses connection "warehouse", which neither the task nor the DAG declare`},
		"no action": {func(d *DAGSpec) { d.Tasks[0].Remote.SQL = "" }, "needs exactly one of sql, http or job"},
		"two actions": {func(d *DAGSpec) { d.Tasks[0].Remote.HTTP = &RemoteHTTP{Endpoint: "/x"} },
			"needs exactly one of sql, http or job"},
		"sql and job": {func(d *DAGSpec) { d.Tasks[0].Remote.Job = json.RawMessage(`{}`) },
			"needs exactly one of sql, http or job"},
		"sql too long": {func(d *DAGSpec) { d.Tasks[0].Remote.SQL = strings.Repeat("x", MaxRemoteSQLBytes+1) },
			"sql is longer than 262144 bytes"},
		"job not an object": {func(d *DAGSpec) { d.Tasks[0].Remote.SQL, d.Tasks[0].Remote.Job = "", json.RawMessage(`[1]`) },
			"job must be a JSON object"},
		"job too long": {func(d *DAGSpec) {
			d.Tasks[0].Remote.SQL = ""
			d.Tasks[0].Remote.Job = json.RawMessage(`{"a":"` + strings.Repeat("x", MaxRemotePayloadBytes) + `"}`)
		}, "job is longer than 65536 bytes"},
		"absolute endpoint": {func(d *DAGSpec) { setHTTP(d, &RemoteHTTP{Endpoint: "https://evil.example/x"}) },
			"http.endpoint must be a path under the connection's host"},
		"scheme relative endpoint": {func(d *DAGSpec) { setHTTP(d, &RemoteHTTP{Endpoint: "//evil.example/x"}) },
			"http.endpoint must be a path under the connection's host"},
		"relative endpoint": {func(d *DAGSpec) { setHTTP(d, &RemoteHTTP{Endpoint: "v1/x"}) },
			"http.endpoint must be a path under the connection's host"},
		"backslash endpoint": {func(d *DAGSpec) { setHTTP(d, &RemoteHTTP{Endpoint: `/\evil.example`}) },
			"http.endpoint must be a path under the connection's host"},
		"unknown method": {func(d *DAGSpec) { setHTTP(d, &RemoteHTTP{Method: "TRACE", Endpoint: "/x"}) },
			`http.method "TRACE" is not GET, POST, PUT, PATCH or DELETE`},
		"credential header": {func(d *DAGSpec) {
			setHTTP(d, &RemoteHTTP{Endpoint: "/x", Headers: map[string]string{"authorization": "Bearer t"}})
		}, `http.headers sets "authorization", which comes from the connection`},
		"cookie header": {func(d *DAGSpec) {
			setHTTP(d, &RemoteHTTP{Endpoint: "/x", Headers: map[string]string{"Cookie": "s=1"}})
		}, `http.headers sets "Cookie", which comes from the connection`},
		"bad header name": {func(d *DAGSpec) {
			setHTTP(d, &RemoteHTTP{Endpoint: "/x", Headers: map[string]string{"X Bad": "1"}})
		}, `http.headers has an invalid name "X Bad"`},
		"header value with a newline": {func(d *DAGSpec) {
			setHTTP(d, &RemoteHTTP{Endpoint: "/x", Headers: map[string]string{"X-A": "1\r\nX-B: 2"}})
		}, `http.headers "X-A" has a line break`},
		"body too long": {func(d *DAGSpec) {
			setHTTP(d, &RemoteHTTP{Method: "POST", Endpoint: "/x", Body: strings.Repeat("x", MaxRemotePayloadBytes+1)})
		}, "http.body is longer than 65536 bytes"},
		"interval too short": {func(d *DAGSpec) { d.Tasks[0].Remote.PollIntervalSeconds = intPtr(MinRemotePollIntervalSeconds - 1) },
			"poll_interval_seconds must be between 30 and 86400"},
		"interval too long": {func(d *DAGSpec) { d.Tasks[0].Remote.PollIntervalSeconds = intPtr(MaxRemotePollIntervalSeconds + 1) },
			"poll_interval_seconds must be between 30 and 86400"},
		"max under the interval": {func(d *DAGSpec) {
			d.Tasks[0].Remote.PollIntervalSeconds, d.Tasks[0].Remote.MaxPollIntervalSeconds = intPtr(120), intPtr(119)
		}, "max_poll_interval_seconds must be between poll_interval_seconds (120) and 86400"},
		"max under the default interval": {func(d *DAGSpec) { d.Tasks[0].Remote.MaxPollIntervalSeconds = intPtr(59) },
			"max_poll_interval_seconds must be between poll_interval_seconds (60) and 86400"},
		"max too long": {func(d *DAGSpec) { d.Tasks[0].Remote.MaxPollIntervalSeconds = intPtr(MaxRemotePollIntervalSeconds + 1) },
			"max_poll_interval_seconds must be between poll_interval_seconds (60) and 86400"},
		"zero timeout": {func(d *DAGSpec) { d.Tasks[0].Remote.TimeoutSeconds = intPtr(0) },
			"timeout_seconds must be between 1 and 2592000"},
		"timeout past the store retention": {func(d *DAGSpec) { d.Tasks[0].Remote.TimeoutSeconds = intPtr(MaxRemoteTimeoutSeconds + 1) },
			"timeout_seconds must be between 1 and 2592000"},
		"negative attach": {func(d *DAGSpec) { d.Tasks[0].Remote.AttachSeconds = intPtr(-1) },
			"attach_seconds must be between 0 and 3600"},
		"attach too long": {func(d *DAGSpec) { d.Tasks[0].Remote.AttachSeconds = intPtr(MaxRemoteAttachSeconds + 1) },
			"attach_seconds must be between 0 and 3600"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			spec := remoteDAG(sqlRemote())
			tc.mutate(spec)
			err := spec.Validate()
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Validate() = %v, want an error containing %q", err, tc.want)
			}
			if tc.want != `task "load_sales" has remote but type "bash"` && !strings.Contains(err.Error(), `"load_sales"`) {
				t.Errorf("Validate() = %v, want it to name the task", err)
			}
		})
	}
}

func setHTTP(d *DAGSpec, h *RemoteHTTP) {
	d.Tasks[0].Remote.SQL, d.Tasks[0].Remote.HTTP = "", h
}

// The bounds are inclusive: a statement, a body and a job of exactly the
// limit pass.
func TestRemoteBoundsAreInclusive(t *testing.T) {
	cases := map[string]*RemoteSpec{
		"sql":            {ConnID: "warehouse", SQL: strings.Repeat("x", MaxRemoteSQLBytes)},
		"body":           {ConnID: "warehouse", HTTP: &RemoteHTTP{Method: "POST", Endpoint: "/", Body: strings.Repeat("x", MaxRemotePayloadBytes)}},
		"job":            {ConnID: "warehouse", Job: json.RawMessage(`{"a":"` + strings.Repeat("x", MaxRemotePayloadBytes-8) + `"}`)},
		"thirty days":    {ConnID: "warehouse", SQL: "select 1", TimeoutSeconds: intPtr(MaxRemoteTimeoutSeconds)},
		"attach at once": {ConnID: "warehouse", SQL: "select 1", AttachSeconds: intPtr(0)},
		"longest attach": {ConnID: "warehouse", SQL: "select 1", AttachSeconds: intPtr(MaxRemoteAttachSeconds)},
		"one second":     {ConnID: "warehouse", SQL: "select 1", TimeoutSeconds: intPtr(1)},
	}
	for name, r := range cases {
		t.Run(name, func(t *testing.T) {
			if err := remoteDAG(r).Validate(); err != nil {
				t.Fatalf("Validate() = %v, want nil", err)
			}
		})
	}
}

// The schema is closed for remote (additionalProperties: false), so a typo
// does not pass silently, and a remote task needs its remote property.
func TestRemoteSchemaIsClosed(t *testing.T) {
	s, err := schemas()
	if err != nil {
		t.Fatal(err)
	}
	http := sqlRemote()
	http.SQL, http.HTTP = "", &RemoteHTTP{Endpoint: "/x"}
	raw, err := json.Marshal(remoteDAG(http))
	if err != nil {
		t.Fatal(err)
	}
	if err := validateAgainst(s.dag, json.RawMessage(raw)); err != nil {
		t.Fatalf("schema refused a valid remote task: %v", err)
	}
	remote := func(doc map[string]any) map[string]any {
		return doc["tasks"].([]any)[0].(map[string]any)["remote"].(map[string]any)
	}
	for name, edit := range map[string]func(map[string]any){
		"unknown remote property": func(doc map[string]any) { remote(doc)["poll_every"] = 5 },
		"unknown http property":   func(doc map[string]any) { remote(doc)["http"].(map[string]any)["verb"] = "GET" },
		"no remote":               func(doc map[string]any) { delete(doc["tasks"].([]any)[0].(map[string]any), "remote") },
		"job not an object":       func(doc map[string]any) { delete(remote(doc), "http"); remote(doc)["job"] = []any{1} },
	} {
		var doc map[string]any
		if err := json.Unmarshal(raw, &doc); err != nil {
			t.Fatal(err)
		}
		edit(doc)
		if err := validateAgainst(s.dag, doc); err == nil {
			t.Errorf("%s: schema accepted it", name)
		}
	}
}

// A remote task is an engine task: refused while experimental.engine is off
// (ADR 0130 item 15).
func TestRemoteIsAnEngineTask(t *testing.T) {
	spec := remoteDAG(sqlRemote())
	if !spec.HasEngineTasks() {
		t.Fatal("HasEngineTasks() = false for a DAG with a remote task")
	}
	err := CheckEngineTasks(false, spec)
	if err == nil || !strings.Contains(err.Error(), `task "load_sales" is a remote task`) {
		t.Fatalf("CheckEngineTasks(false) = %v, want the remote task refused", err)
	}
	if err := CheckEngineTasks(true, spec); err != nil {
		t.Fatalf("CheckEngineTasks(true) = %v, want nil", err)
	}
}

// The effective poll settings fill the defaults of ADR 0130 item 1: the
// wait backs off by default, to ten times the interval within a day.
func TestRemotePollDefaults(t *testing.T) {
	cases := map[string]struct {
		r             RemoteSpec
		interval, max int
	}{
		"defaults":      {RemoteSpec{}, DefaultRemotePollIntervalSeconds, 600},
		"interval only": {RemoteSpec{PollIntervalSeconds: intPtr(30)}, 30, 300},
		"cap at a day":  {RemoteSpec{PollIntervalSeconds: intPtr(MaxRemotePollIntervalSeconds / 2)}, MaxRemotePollIntervalSeconds / 2, MaxRemotePollIntervalSeconds},
		"longest":       {RemoteSpec{PollIntervalSeconds: intPtr(MaxRemotePollIntervalSeconds)}, MaxRemotePollIntervalSeconds, MaxRemotePollIntervalSeconds},
		"fixed by hand": {RemoteSpec{PollIntervalSeconds: intPtr(30), MaxPollIntervalSeconds: intPtr(30)}, 30, 30},
		"max only":      {RemoteSpec{MaxPollIntervalSeconds: intPtr(900)}, DefaultRemotePollIntervalSeconds, 900},
		"both":          {RemoteSpec{PollIntervalSeconds: intPtr(10), MaxPollIntervalSeconds: intPtr(640)}, 10, 640},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			interval, maxInterval := tc.r.PollIntervals()
			if interval != tc.interval || maxInterval != tc.max {
				t.Fatalf("PollIntervals() = %d, %d; want %d, %d", interval, maxInterval, tc.interval, tc.max)
			}
		})
	}
}

// The wait after the n-th poll doubles from the interval and stops at the
// max, without overflowing for a large n (ADR 0130 item 1).
func TestRemotePollWait(t *testing.T) {
	r := RemoteSpec{PollIntervalSeconds: intPtr(10), MaxPollIntervalSeconds: intPtr(100)}
	for n, want := range map[int]int{0: 10, 1: 20, 2: 40, 3: 80, 4: 100, 5: 100, 62: 100, 63: 100, 1000: 100, -1: 10} {
		if got := r.PollWaitSeconds(n); got != want {
			t.Errorf("PollWaitSeconds(%d) = %d, want %d", n, got, want)
		}
	}
	fixed := RemoteSpec{PollIntervalSeconds: intPtr(30), MaxPollIntervalSeconds: intPtr(30)}
	for _, n := range []int{0, 1, 7} {
		if got := fixed.PollWaitSeconds(n); got != 30 {
			t.Errorf("fixed PollWaitSeconds(%d) = %d, want 30", n, got)
		}
	}
	byDefault := RemoteSpec{}
	for n, want := range map[int]int{0: 60, 1: 120, 2: 240, 3: 480, 4: 600, 9: 600} {
		if got := byDefault.PollWaitSeconds(n); got != want {
			t.Errorf("default PollWaitSeconds(%d) = %d, want %d", n, got, want)
		}
	}
	big := RemoteSpec{PollIntervalSeconds: intPtr(MaxRemotePollIntervalSeconds - 1), MaxPollIntervalSeconds: intPtr(MaxRemotePollIntervalSeconds)}
	if got := big.PollWaitSeconds(40); got != MaxRemotePollIntervalSeconds {
		t.Errorf("PollWaitSeconds(40) near the bound = %d, want %d", got, MaxRemotePollIntervalSeconds)
	}
}

// CancelOnStop defaults to true (ADR 0130 item 1).
func TestRemoteCancelsOnStopByDefault(t *testing.T) {
	no, yes := false, true
	for _, tc := range []struct {
		v    *bool
		want bool
	}{{nil, true}, {&yes, true}, {&no, false}} {
		if got := (RemoteSpec{CancelOnStop: tc.v}).CancelsOnStop(); got != tc.want {
			t.Errorf("CancelsOnStop(%v) = %v, want %v", tc.v, got, tc.want)
		}
	}
}

// The dag.json round trip keeps every field, and an empty action is left
// out, so the engine sees exactly what the compiler wrote.
func TestRemoteJSONRoundTrip(t *testing.T) {
	no := false
	in := RemoteSpec{
		ConnID: "api", HTTP: &RemoteHTTP{Method: "POST", Endpoint: "/jobs", Headers: map[string]string{"X-A": "1"}, Body: "{}"},
		PollIntervalSeconds: intPtr(15), MaxPollIntervalSeconds: intPtr(300), TimeoutSeconds: intPtr(7200), CancelOnStop: &no,
	}
	b, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"conn_id":"api","http":{"method":"POST","endpoint":"/jobs","headers":{"X-A":"1"},"body":"{}"},` +
		`"poll_interval_seconds":15,"max_poll_interval_seconds":300,"timeout_seconds":7200,"cancel_on_stop":false}`
	if string(b) != want {
		t.Fatalf("json = %s\nwant   %s", b, want)
	}
}

// TaskRemoteJSON is the remote spec the agent will hand the engine: nil for
// any other task.
func TestTaskRemoteJSON(t *testing.T) {
	spec := remoteDAG(sqlRemote())
	b, err := spec.Tasks[0].RemoteJSON()
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != `{"conn_id":"warehouse","sql":"insert into sales select * from staging"}` {
		t.Fatalf("RemoteJSON() = %s", b)
	}
	other, err := TaskSpec{TaskID: "b", Type: TaskTypeBash}.RemoteJSON()
	if err != nil || other != nil {
		t.Fatalf("RemoteJSON() of a bash task = %s, %v; want nil, nil", other, err)
	}
}

// Header names are RFC 9110 tokens: letters, digits and the listed symbols,
// tested at the edge of each range.
func TestRemoteHeaderNames(t *testing.T) {
	for _, name := range []string{"a", "z", "A", "Z", "0", "9", "!", "~", "`", "X-Request-Id", "x_y.z+1"} {
		if !validHeaderName(name) {
			t.Errorf("validHeaderName(%q) = false, want true", name)
		}
	}
	for _, name := range []string{"", "(", ",", "{", "@", "[", "/", ":", "\"", " ", "X Y", "é"} {
		if validHeaderName(name) {
			t.Errorf("validHeaderName(%q) = true, want false", name)
		}
	}
}

// The longest cap is accepted, so the bound is inclusive at both ends.
func TestRemoteLongestCap(t *testing.T) {
	r := sqlRemote()
	r.MaxPollIntervalSeconds = intPtr(MaxRemotePollIntervalSeconds)
	if err := remoteDAG(r).Validate(); err != nil {
		t.Fatalf("Validate() = %v, want nil", err)
	}
}

// The poke rate counts one poke per task per capped wait across the runs
// that may be active at once, and register warns past RemotePokeWarnRate
// (ADR 0130 item 13).
func TestRemotePokeRate(t *testing.T) {
	withTasks := func(n, maxActiveRuns int, r func() *RemoteSpec) *DAGSpec {
		d := remoteDAG(r())
		d.MaxActiveRuns = maxActiveRuns
		d.Tasks = d.Tasks[:0]
		for i := 0; i < n; i++ {
			d.Tasks = append(d.Tasks, TaskSpec{TaskID: fmt.Sprintf("wait_%d", i), Type: TaskTypeRemote, Connections: []string{"warehouse"}, Remote: r()})
		}
		d.Tasks = append(d.Tasks, TaskSpec{TaskID: "after", Type: TaskTypePython})
		return d
	}
	fixed := func(s int) func() *RemoteSpec {
		return func() *RemoteSpec {
			r := sqlRemote()
			r.PollIntervalSeconds, r.MaxPollIntervalSeconds = intPtr(s), intPtr(s)
			return r
		}
	}
	cases := map[string]struct {
		d    *DAGSpec
		rate float64
		warn bool
	}{
		"no remote task": {&DAGSpec{Tasks: []TaskSpec{{TaskID: "a", Type: TaskTypePython}}}, 0, false},
		// Register validates before it counts; these specs never get that
		// far, and counting them must neither panic nor divide by zero.
		"remote task without its spec": {&DAGSpec{Tasks: []TaskSpec{{TaskID: "a", Type: TaskTypeRemote}}}, 0, false},
		"zero cap, not validated": {&DAGSpec{Tasks: []TaskSpec{{TaskID: "a", Type: TaskTypeRemote,
			Remote: &RemoteSpec{ConnID: "w", SQL: "s", MaxPollIntervalSeconds: intPtr(0)}}}}, 0, false},
		// The jitter and the 1 s buckets of ADR 0130 item 5 make the mean
		// wait 0.9 of the cap less half a bucket: 539.5 s at the default
		// cap, 53.5 s at a fixed minute.
		"defaults, 16 runs assumed":     {withTasks(100, 0, sqlRemote), 100 * 16 / 539.5, false},
		"defaults, one run":             {withTasks(1000, 1, sqlRemote), 1000 / 539.5, false},
		"fixed minute, one run":         {withTasks(267, 1, fixed(60)), 267 / 53.5, false},
		"fixed minute, just past":       {withTasks(268, 1, fixed(60)), 268 / 53.5, true},
		"defaults, many tasks and runs": {withTasks(200, 16, sqlRemote), 200 * 16 / 539.5, true},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if got := tc.d.RemotePokeRate(); math.Abs(got-tc.rate) > 1e-9 {
				t.Fatalf("RemotePokeRate() = %v, want %v", got, tc.rate)
			}
			w := tc.d.RemotePokeWarning()
			if (w != "") != tc.warn {
				t.Fatalf("RemotePokeWarning() = %q, want a warning: %v", w, tc.warn)
			}
			if tc.warn && !strings.Contains(w, "max_poll_interval_seconds") {
				t.Fatalf("warning %q does not name the setting to change", w)
			}
		})
	}
}

// The defaults of ADR 0130 items 4 and 1: the first pod stays attached two
// minutes, and a job may run a day.
func TestRemoteAttachAndTimeoutDefaults(t *testing.T) {
	var r RemoteSpec
	if got := r.EffectiveAttachSeconds(); got != 120 {
		t.Errorf("EffectiveAttachSeconds() = %d, want 120", got)
	}
	if got := r.EffectiveTimeoutSeconds(); got != 86400 {
		t.Errorf("EffectiveTimeoutSeconds() = %d, want 86400", got)
	}
	r.AttachSeconds, r.TimeoutSeconds = intPtr(0), intPtr(600)
	if got := r.EffectiveAttachSeconds(); got != 0 {
		t.Errorf("EffectiveAttachSeconds() with 0 = %d, want 0 (detach at once)", got)
	}
	if got := r.EffectiveTimeoutSeconds(); got != 600 {
		t.Errorf("EffectiveTimeoutSeconds() = %d, want 600", got)
	}
}

// While attached the pod polls every 5 s for the first 30 s, then every
// 10 s (ADR 0130 item 4).
func TestRemoteAttachedPollWait(t *testing.T) {
	for elapsed, want := range map[time.Duration]time.Duration{
		0: 5 * time.Second, 29 * time.Second: 5 * time.Second, 30 * time.Second: 10 * time.Second,
		90 * time.Second: 10 * time.Second,
	} {
		if got := AttachedPollWait(elapsed); got != want {
			t.Errorf("AttachedPollWait(%s) = %s, want %s", elapsed, got, want)
		}
	}
}

// The next poke is the backed off wait shortened by up to 20% and moved
// down to a whole second, the scheduler's tick, so it is never later than the wait (the wait is
// the maximum staleness, ADR 0130 item 5) and pokes of many tasks fall in
// shared buckets (item 3).
func TestRemoteNextPokeAt(t *testing.T) {
	now := time.Date(2026, 12, 27, 10, 0, 2, 500_000_000, time.UTC)
	r := RemoteSpec{PollIntervalSeconds: intPtr(60), MaxPollIntervalSeconds: intPtr(600)}
	cases := []struct {
		n    int
		u    float64
		want time.Time
	}{
		{0, 0, time.Date(2026, 12, 27, 10, 1, 2, 0, time.UTC)},      // 10:01:02.5 down to 10:01:02
		{0, 0.999, time.Date(2026, 12, 27, 10, 0, 50, 0, time.UTC)}, // 48.01 s: 10:00:50.51 down to 10:00:50
		{0, 0.5, time.Date(2026, 12, 27, 10, 0, 56, 0, time.UTC)},   // 54 s: 10:00:56.5 down to 10:00:56
		{4, 0, time.Date(2026, 12, 27, 10, 10, 2, 0, time.UTC)},     // the cap, 600 s
		{4, 0.5, time.Date(2026, 12, 27, 10, 9, 2, 0, time.UTC)},    // 540 s
		{1, 0.25, time.Date(2026, 12, 27, 10, 1, 56, 0, time.UTC)},  // 120 x 0.95 = 114 s: 10:01:56.5 down to 10:01:56
	}
	for _, tc := range cases {
		got := r.NextPokeAt(now, tc.n, tc.u)
		want := tc.want
		if !got.Equal(want) {
			t.Errorf("NextPokeAt(n=%d, u=%v) = %s, want %s", tc.n, tc.u, got.Format(time.RFC3339Nano), want.Format(time.RFC3339Nano))
		}
		if got.Sub(now) > time.Duration(r.PollWaitSeconds(tc.n))*time.Second {
			t.Errorf("NextPokeAt(n=%d) is %s after now, later than the wait", tc.n, got.Sub(now))
		}
		if got.UnixNano()%int64(RemotePokeBucket) != 0 {
			t.Errorf("NextPokeAt(n=%d) = %s is not on a %s boundary", tc.n, got, RemotePokeBucket)
		}
	}
	// u outside [0, 1) is clamped, so a bad random source cannot push the
	// poke past the wait or before 80% of it.
	if got := r.NextPokeAt(now, 0, 7); !got.Equal(time.Date(2026, 12, 27, 10, 0, 50, 0, time.UTC)) {
		t.Errorf("NextPokeAt(u=7) = %s, want the 80%% floor bucket", got)
	}
	if got := r.NextPokeAt(now, 0, -3); !got.Equal(time.Date(2026, 12, 27, 10, 1, 2, 0, time.UTC)) {
		t.Errorf("NextPokeAt(u=-3) = %s, want the full wait", got)
	}
}
