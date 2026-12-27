package dagspec

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

// dag builds a dag.json with two tasks, b after a, and the given schedule and
// pool_slots on b. An empty schedule leaves the field out. edit, when given,
// changes the document before it is encoded.
func dag(schedule string, slots int, edit ...func(spec map[string]any)) []byte {
	a := map[string]any{"task_id": "a", "type": "python", "entrypoint": "orders:extract"}
	b := map[string]any{"task_id": "b", "type": "python", "entrypoint": "orders:load", "depends_on": []string{"a"}}
	if slots > 0 {
		b["pool_slots"] = slots
	}
	spec := map[string]any{
		"schema_version": "1.0",
		"dag_id":         "orders",
		"dag_version":    "v1",
		"image":          "registry.example.com/orders:v1",
		"tasks":          []any{a, b},
	}
	if schedule != "" {
		spec["schedule"] = schedule
	}
	for _, e := range edit {
		e(spec)
	}
	out, err := json.Marshal(spec)
	if err != nil {
		panic(err)
	}
	return out
}

func TestValidateAcceptsAValidDAG(t *testing.T) {
	if err := Validate(dag("0 * * * *", 0)); err != nil {
		t.Fatalf("Validate: %v", err)
	}
}

func TestValidateRefusesWhatRegistrationRefuses(t *testing.T) {
	cases := map[string]struct {
		in   []byte
		want string
	}{
		"empty":            {nil, "empty"},
		"not json":         {[]byte("{"), "does not decode"},
		"schema violation": {dag("", 0, func(s map[string]any) { s["dag_id"] = "has space" }), "/dag_id"},
		"cycle": {dag("", 0, func(s map[string]any) {
			s["tasks"].([]any)[0].(map[string]any)["depends_on"] = []string{"b"}
		}), "cyclic"},
		"bad cron": {dag("* * * *", 0), "invalid schedule"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			err := Validate(c.in)
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("Validate = %v, want an error naming %q", err, c.want)
			}
		})
	}
}

// The server decodes the body into its spec type before it validates, so a
// field the format does not know is dropped, not refused. Validate must agree
// with it, or a caller would refuse a DAG the server registers.
func TestValidateDropsAnUnknownFieldAsTheServerDoes(t *testing.T) {
	if err := Validate(dag("", 0, func(s map[string]any) { s["bogus"] = 1 })); err != nil {
		t.Fatalf("Validate: %v", err)
	}
}

func TestCheckLimits(t *testing.T) {
	l := Limits{MinScheduleIntervalSeconds: 300, MaxTaskPoolSlots: 2}
	if err := CheckLimits(dag("*/5 * * * *", 2), l); err != nil {
		t.Fatalf("within limits: %v", err)
	}
	if err := CheckLimits(dag("* * * * *", 0), l); !errors.Is(err, ErrLimitExceeded) || !strings.Contains(err.Error(), "min_schedule_interval_seconds") {
		t.Fatalf("schedule too often: %v", err)
	}
	if err := CheckLimits(dag("", 3), l); !errors.Is(err, ErrLimitExceeded) || !strings.Contains(err.Error(), "max_task_pool_slots") {
		t.Fatalf("task too large: %v", err)
	}
	if err := CheckLimits(dag("* * * * *", 9), Limits{}); err != nil {
		t.Fatalf("zero limits are unlimited: %v", err)
	}
	if err := CheckLimits(dag("* * * *", 0), Limits{}); err == nil {
		t.Fatal("CheckLimits skipped Validate")
	}
}

func TestMinScheduleInterval(t *testing.T) {
	if gap, ok := MinScheduleInterval("*/15 * * * *"); !ok || gap != 15*time.Minute {
		t.Fatalf("*/15: %v %v", gap, ok)
	}
	if _, ok := MinScheduleInterval("@once"); ok {
		t.Fatal("@once has no interval")
	}
}

func TestSchemaIsTheOneValidateApplies(t *testing.T) {
	var s map[string]any
	if err := json.Unmarshal(Schema(), &s); err != nil {
		t.Fatalf("Schema is not JSON: %v", err)
	}
	if s["title"] != "Dexaflow DAG Specification" {
		t.Fatalf("title = %v", s["title"])
	}
	Schema()[0] = 'x'
	if Schema()[0] != '{' {
		t.Fatal("Schema returned the embedded bytes, not a copy")
	}
}

// A stream's data task opens 2 source connections by default (ADR 0128 item
// 4). The server assigns them before it checks max_task_pool_slots, so
// CheckLimits does too and answers what the server answers.
func TestCheckLimitsCountsAStreamReadersConnections(t *testing.T) {
	stream := func(role, dep string) map[string]any {
		task := map[string]any{"task_id": "orders." + role, "task_group": "orders", "type": "stream",
			"connections": []string{"pg", "lake"}, "stream": map[string]any{"name": "orders", "role": role}}
		if dep != "" {
			task["depends_on"] = []string{dep}
		}
		return task
	}
	spec := dag("", 0, func(spec map[string]any) {
		spec["task_groups"] = []any{map[string]any{"group_id": "orders"}}
		spec["streams"] = map[string]any{"orders": map[string]any{
			"source": map[string]any{"conn_id": "pg", "table": "orders"},
			"sink":   map[string]any{"conn_id": "lake", "path": "raw/orders"}}}
		spec["tasks"] = []any{stream("plan", ""), stream("data", "orders.plan"), stream("commit", "orders.data")}
	})
	if err := Validate(spec); err != nil {
		t.Fatalf("stream DAG: %v", err)
	}
	err := CheckLimits(spec, Limits{MaxTaskPoolSlots: 1})
	if !errors.Is(err, ErrLimitExceeded) || !strings.Contains(err.Error(), `task "orders.data" opens 2 connections`) {
		t.Fatalf("max_task_pool_slots 1: %v, want the data task's 2 connections refused", err)
	}
	if err := CheckLimits(spec, Limits{MaxTaskPoolSlots: 2}); err != nil {
		t.Fatalf("max_task_pool_slots 2: %v", err)
	}
}
