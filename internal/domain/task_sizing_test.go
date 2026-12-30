package domain

import (
	"fmt"
	"testing"
)

// sizingConfigs is every combination of executor.unit (set or not),
// executor.defaults.resources and executor.defaults.limits (none, cpu,
// memory, both, with and without default requests), the space the property
// tests below cover.
func sizingConfigs(t *testing.T) map[string]TaskSizing {
	t.Helper()
	unit, err := ParseResourceUnit(ResourceUnitConfig{CPU: "250m", Memory: "512Mi"})
	if err != nil {
		t.Fatal(err)
	}
	bases := map[string]*Resources{
		"none":   nil,
		"cpu":    {Requests: &ResourceQuantity{CPU: "500m"}, Limits: &ResourceQuantity{CPU: "500m"}},
		"memory": {Requests: &ResourceQuantity{Memory: "512Mi"}, Limits: &ResourceQuantity{Memory: "512Mi"}},
		"both":   {Requests: &ResourceQuantity{CPU: "500m", Memory: "512Mi"}, Limits: &ResourceQuantity{CPU: "500m", Memory: "512Mi"}},
	}
	limits := map[string]TaskDefaultsConfig{
		"none":   {},
		"cpu":    {LimitsCPU: "2"},
		"memory": {LimitsMemory: "4Gi"},
		"both":   {LimitsCPU: "2", LimitsMemory: "4Gi"},
		// Default requests below the limits (#3121).
		"both with requests": {LimitsCPU: "2", LimitsMemory: "4Gi", RequestsCPU: "250m", RequestsMemory: "512Mi"},
		"cpu with request":   {LimitsCPU: "2", RequestsCPU: "250m"},
	}
	out := map[string]TaskSizing{}
	for _, u := range []*ResourceUnit{nil, unit} {
		for bn, b := range bases {
			for ln, l := range limits {
				dl, err := ParseTaskDefaults(l)
				if err != nil {
					t.Fatal(err)
				}
				out[fmt.Sprintf("unit=%v resources=%s limits=%s", u != nil, bn, ln)] = TaskSizing{Unit: u, Base: b, Limits: dl}
			}
		}
	}
	return out
}

// sizingTasks covers a task with no resources, requests only, limits only,
// both, ephemeral storage only, a limit below and above the defaults, and a
// task of size 2.
func sizingTasks() map[string]TaskSpec {
	res := func(req, lim *ResourceQuantity) *Resources { return &Resources{Requests: req, Limits: lim} }
	return map[string]TaskSpec{
		"nothing":            {},
		"requests only":      {Resources: res(&ResourceQuantity{CPU: "250m"}, nil)},
		"memory request":     {Resources: res(&ResourceQuantity{Memory: "128Mi"}, nil)},
		"limits only":        {Resources: res(nil, &ResourceQuantity{CPU: "1", Memory: "1Gi"})},
		"small limit":        {Resources: res(nil, &ResourceQuantity{CPU: "250m"})},
		"large limit":        {Resources: res(nil, &ResourceQuantity{CPU: "8", Memory: "16Gi"})},
		"both":               {Resources: res(&ResourceQuantity{CPU: "100m"}, &ResourceQuantity{CPU: "500m"})},
		"same as defaults":   {Resources: res(&ResourceQuantity{CPU: "500m", Memory: "512Mi"}, &ResourceQuantity{CPU: "500m", Memory: "512Mi"})},
		"ephemeral only":     {Resources: res(nil, &ResourceQuantity{EphemeralStorage: "10Gi"})},
		"ephemeral request":  {Resources: res(&ResourceQuantity{EphemeralStorage: "50Gi"}, nil)},
		"size 2":             {PoolSlots: 2},
		"equal in millicpus": {Resources: res(nil, &ResourceQuantity{CPU: "2000m", Memory: "4Gi"})},
	}
}

// TestWarmTaskRunsAsDedicated is the property #3127 asks for: whatever the
// configuration, a task placed on a warm worker gets there exactly the limits
// it would get on a dedicated pod, in every dimension, and reserves no more
// than the warm pod does in a dimension the warm pod reserves. Before, the warm pod and the placement decision kept
// their own copies of the rule, and a task could land on a warm worker with a
// larger, a smaller or a dropped limit (#3124).
func TestWarmTaskRunsAsDedicated(t *testing.T) {
	for cn, s := range sizingConfigs(t) {
		var warm Resources
		if w := s.WarmPod(); w != nil {
			warm = *w
		}
		for tn, task := range sizingTasks() {
			if s.WarmReason(task) != "" {
				continue
			}
			got := s.Resolve(task)
			gl, wl := quantities(got.Limits), quantities(warm.Limits)
			if !sameQuantity(gl.CPU, wl.CPU) || !sameQuantity(gl.Memory, wl.Memory) || !sameQuantity(gl.EphemeralStorage, wl.EphemeralStorage) {
				t.Errorf("%s, task %s: fits warm, limits %+v on a dedicated pod, warm pod %+v", cn, tn, gl, wl)
			}
			gr, wr := effectiveRequests(got), effectiveRequests(warm)
			for _, d := range [][2]string{{gr.CPU, wr.CPU}, {gr.Memory, wr.Memory}, {gr.EphemeralStorage, wr.EphemeralStorage}} {
				if d[0] != "" && d[1] != "" && !notAbove(d[0], d[1]) {
					t.Errorf("%s, task %s: fits warm, requests %+v above the warm pod's %+v", cn, tn, gr, wr)
				}
			}
		}
	}
}

// TestTaskDeclaringNothingAlwaysFitsWarm: the warm pod is sized for a task
// that declares nothing, so such a task is never sent to a dedicated pod.
func TestTaskDeclaringNothingAlwaysFitsWarm(t *testing.T) {
	for cn, s := range sizingConfigs(t) {
		if r := s.WarmReason(TaskSpec{}); r != "" {
			t.Errorf("%s: a task declaring nothing does not fit warm: %s", cn, r)
		}
	}
}

// TestWarmReasonCases pins the cases #3127 lists, without a unit.
func TestWarmReasonCases(t *testing.T) {
	dl, err := ParseDefaultLimits("2", "")
	if err != nil {
		t.Fatal(err)
	}
	base := &Resources{Requests: &ResourceQuantity{CPU: "500m", Memory: "512Mi"}, Limits: &ResourceQuantity{CPU: "500m", Memory: "512Mi"}}
	burst, err := ParseTaskDefaults(TaskDefaultsConfig{LimitsCPU: "2", LimitsMemory: "4Gi", RequestsCPU: "250m", RequestsMemory: "512Mi"})
	if err != nil {
		t.Fatal(err)
	}
	tasks := sizingTasks()
	cases := []struct {
		name string
		s    TaskSizing
		task string
		fits bool
	}{
		{"requests only: 2 CPU dedicated, 500m warm", TaskSizing{Base: base, Limits: dl}, "requests only", false},
		{"requests only, no default limit: unbounded dedicated", TaskSizing{Base: base}, "requests only", false},
		{"ephemeral storage limit is not dropped", TaskSizing{Base: base}, "ephemeral only", false},
		{"ephemeral storage request above the warm pod's", TaskSizing{Base: &Resources{Requests: &ResourceQuantity{EphemeralStorage: "1Gi"}, Limits: &ResourceQuantity{EphemeralStorage: "100Gi"}}}, "ephemeral request", false},
		{"nothing configured, task declares a request", TaskSizing{}, "requests only", true},
		{"declared limit below the warm size", TaskSizing{Base: base}, "small limit", false},
		{"same resources as the default", TaskSizing{Base: base}, "same as defaults", true},
		{"limits equal in another notation", TaskSizing{Limits: mustLimits(t, "2", "4Gi")}, "equal in millicpus", true},
		{"nothing configured, task declares limits", TaskSizing{}, "limits only", false},
		{"nothing configured, task declares nothing", TaskSizing{}, "nothing", true},
		{"default requests: a smaller request stays warm", TaskSizing{Limits: burst}, "requests only", true},
		{"default requests: a smaller memory request stays warm", TaskSizing{Limits: burst}, "memory request", true},
		{"default requests: a request above the default one", TaskSizing{Limits: burst}, "both", false},
	}
	for _, c := range cases {
		if got := c.s.WarmReason(tasks[c.task]) == ""; got != c.fits {
			t.Errorf("%s: fits warm = %v, want %v (%q)", c.name, got, c.fits, c.s.WarmReason(tasks[c.task]))
		}
	}
}

// TestWarmReasonUnitUnchanged: with executor.unit the rule of ADR 0066 §3
// holds as before, only a size 1 task declaring no resources goes warm.
func TestWarmReasonUnitUnchanged(t *testing.T) {
	unit, err := ParseResourceUnit(ResourceUnitConfig{CPU: "250m", Memory: "512Mi"})
	if err != nil {
		t.Fatal(err)
	}
	s := TaskSizing{Unit: unit, Limits: mustLimits(t, "2", "4Gi")}
	for tn, task := range sizingTasks() {
		want := task.EffectivePoolSlots() == 1 && task.Resources == nil
		if got := s.WarmReason(task) == ""; got != want {
			t.Errorf("task %s: fits warm = %v, want %v", tn, got, want)
		}
	}
	w := s.WarmPod()
	if w == nil || w.Limits.CPU != "250m" || w.Limits.Memory != "512Mi" || w.Requests.CPU != "250m" {
		t.Errorf("warm pod with a unit = %+v, want one unit", w)
	}
}

func mustLimits(t *testing.T, cpu, memory string) *DefaultLimits {
	t.Helper()
	l, err := ParseDefaultLimits(cpu, memory)
	if err != nil {
		t.Fatal(err)
	}
	return l
}
