package domain

import (
	"strconv"

	"k8s.io/apimachinery/pkg/api/resource"
)

// TaskSizing is the one rule that decides a task pod's CPU, memory and
// ephemeral storage (#3127). A dedicated pod, the warm worker pod (ADR 0058)
// and the choice of which tasks may run on a warm worker all derive from it,
// so they cannot disagree: before, each kept its own copy, and a default one
// of them forgot gave the same task a different ceiling depending on where it
// landed (#3124).
//
// Unit is executor.unit (ADR 0066 §3), Base the L0 default of
// executor.defaults.resources (ADR 0023), Limits executor.defaults.limits_*
// (#537). Any of them may be nil.
type TaskSizing struct {
	Unit   *ResourceUnit
	Base   *Resources
	Limits *DefaultLimits
}

// Resolve is what task t gets on a dedicated pod. With a unit the unit sizes
// every task (ResourceUnit.Apply). Without one the task's own resources win
// per dimension, Base fills each dimension the task left empty (#802), and the
// default limits fill any CPU or memory limit still empty.
func (s TaskSizing) Resolve(t TaskSpec) Resources {
	if s.Unit != nil {
		return *s.Unit.Apply(t)
	}
	var own Resources
	if t.Resources != nil {
		own = *t.Resources
	}
	return s.Limits.Apply(FillDimensions(own, s.Base))
}

// WarmPod is what a warm worker pod gets. A warm pod is created before any
// task is known, so it is sized for a task that declares nothing: one unit
// with a unit set, otherwise Resolve of an empty task. Nil when that sets
// nothing, leaving the pod unsized.
func (s TaskSizing) WarmPod() *Resources {
	if s.Unit != nil {
		cpu, memory := s.Unit.times(1)
		return &Resources{
			Requests: &ResourceQuantity{CPU: cpu, Memory: memory},
			Limits:   &ResourceQuantity{CPU: cpu, Memory: memory},
		}
	}
	r := s.Resolve(TaskSpec{})
	if r.Requests == nil && r.Limits == nil {
		return nil
	}
	return &r
}

// WarmReason is why task t may not run on a warm worker, or "" when it may.
// With a unit a warm pod is one unit, so only a size 1 task that declares no
// resources fits (ADR 0066 §3, unchanged). Without one, t fits only when it
// would run on the warm pod exactly as on a dedicated pod: the same limit in
// every dimension (CPU, memory and ephemeral storage, an empty limit matching
// only an empty one), and no request above what the warm pod reserves in a
// dimension it reserves. So a task never gets a larger or a smaller ceiling,
// or a dropped one, by landing on a warm worker. Where the warm pod reserves
// nothing, the limit is empty on both pods too (the limits are equal), so the
// task runs unbounded either way and only the scheduler's reservation for its
// request differs; it stays warm, as before.
func (s TaskSizing) WarmReason(t TaskSpec) string {
	if s.Unit != nil {
		switch {
		case t.EffectivePoolSlots() == 1 && t.Resources == nil:
			return ""
		case t.EffectivePoolSlots() != 1:
			return "size " + strconv.Itoa(t.EffectivePoolSlots()) + " is above the warm pod's 1 unit"
		}
		return "resources set (a warm pod is 1 unit)"
	}
	if t.Resources == nil {
		return ""
	}
	var warm Resources
	if w := s.WarmPod(); w != nil {
		warm = *w
	}
	got := s.Resolve(t)
	gl, wl := quantities(got.Limits), quantities(warm.Limits)
	for _, d := range []struct{ name, got, warm string }{
		{"cpu", gl.CPU, wl.CPU},
		{"memory", gl.Memory, wl.Memory},
		{"ephemeral storage", gl.EphemeralStorage, wl.EphemeralStorage},
	} {
		if !sameQuantity(d.got, d.warm) {
			return d.name + " limit differs from the warm pod's"
		}
	}
	gr, wr := effectiveRequests(got), effectiveRequests(warm)
	for _, d := range []struct{ name, got, warm string }{
		{"cpu", gr.CPU, wr.CPU},
		{"memory", gr.Memory, wr.Memory},
		{"ephemeral storage", gr.EphemeralStorage, wr.EphemeralStorage},
	} {
		if d.got != "" && d.warm != "" && !notAbove(d.got, d.warm) {
			return d.name + " request is above the warm pod's"
		}
	}
	return ""
}

// FillDimensions copies into r, for each of cpu, memory and ephemeral storage,
// the request and limit of base when r sets neither for that dimension. A
// dimension r sets at all stays entirely r's: taking base's request beside r's
// own limit could ask for more than the limit, which the API server refuses.
// Without this, a task declaring only an ephemeral-storage limit (ADR 0054)
// dropped the platform cpu and memory default and ran BestEffort.
func FillDimensions(r Resources, base *Resources) Resources {
	if base == nil {
		return r
	}
	req, lim := quantities(r.Requests), quantities(r.Limits)
	baseReq, baseLim := quantities(base.Requests), quantities(base.Limits)
	fill := func(req, lim *string, baseReq, baseLim string) {
		if *req == "" && *lim == "" {
			*req, *lim = baseReq, baseLim
		}
	}
	fill(&req.CPU, &lim.CPU, baseReq.CPU, baseLim.CPU)
	fill(&req.Memory, &lim.Memory, baseReq.Memory, baseLim.Memory)
	fill(&req.EphemeralStorage, &lim.EphemeralStorage, baseReq.EphemeralStorage, baseLim.EphemeralStorage)
	out := r
	out.Requests, out.Limits = nil, nil
	if req != (ResourceQuantity{}) {
		out.Requests = &req
	}
	if lim != (ResourceQuantity{}) {
		out.Limits = &lim
	}
	return out
}

func quantities(q *ResourceQuantity) ResourceQuantity {
	if q == nil {
		return ResourceQuantity{}
	}
	return *q
}

// effectiveRequests is what the pod reserves per dimension: the request, or
// the limit where the request is empty, as Kubernetes sets it.
func effectiveRequests(r Resources) ResourceQuantity {
	req, lim := quantities(r.Requests), quantities(r.Limits)
	pick := func(a, b string) string {
		if a != "" {
			return a
		}
		return b
	}
	return ResourceQuantity{
		CPU:              pick(req.CPU, lim.CPU),
		Memory:           pick(req.Memory, lim.Memory),
		EphemeralStorage: pick(req.EphemeralStorage, lim.EphemeralStorage),
	}
}

// sameQuantity reports whether a and b are the same amount ("1" and "1000m"
// are), with empty equal only to empty. Values that do not parse compare as
// text.
func sameQuantity(a, b string) bool {
	if a == "" || b == "" {
		return a == b
	}
	qa, errA := resource.ParseQuantity(a)
	qb, errB := resource.ParseQuantity(b)
	if errA != nil || errB != nil {
		return a == b
	}
	return qa.Cmp(qb) == 0
}
